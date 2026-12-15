use super::*;
use cognivium_common::SharedMemoryBudget;
use serde_json::json;

fn document() -> Value {
    json!({"shapes":[{"shape_id":"s","target":"resource","properties":[{"path":"p"}]}]})
}

#[test]
fn unknown_schema_fields_fail_closed_at_every_level_without_echoing_values() {
    let known = document();
    for (where_, key, location) in [
        (0, "script", "document"),
        (1, "closedx", "shapes[0]"),
        (2, "max_lenght", "shapes[0].properties[0]"),
        (2, "pattern", "shapes[0].properties[0]"),
        (2, "maxLength", "shapes[0].properties[0]"),
    ] {
        let mut input = known.clone();
        let object = match where_ {
            0 => input.as_object_mut().unwrap(),
            1 => input["shapes"][0].as_object_mut().unwrap(),
            _ => input["shapes"][0]["properties"][0].as_object_mut().unwrap(),
        };
        object.insert(key.into(), json!("private-rule-body-never-echo"));
        let error = compile_shapes(&input, SemanticLimits::default()).unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED_SHAPE_FIELD");
        assert!(error.message.contains(key) && error.message.contains(location));
        assert!(!error.message.contains("private-rule-body-never-echo"));
        for profile in [ShapeProfile::Legacy, ShapeProfile::ExpandedValues] {
            let legacy =
                compile_shapes_for_profile(&input, SemanticLimits::default(), profile).unwrap();
            assert_eq!(
                legacy.digest,
                compile_shapes(&known, SemanticLimits::default())
                    .unwrap()
                    .digest
            );
        }
    }
}

#[test]
fn arbitrary_constraint_data_remains_data_and_preserves_json_validation() {
    let object = json!({"max_lenght":8,"pattern":"literal-data","nested":{"closedx":true}});
    let input = json!({"shapes":[{"shape_id":"s","target":"resource","properties":[{
        "path":"p","datatype":"object","in":[object.clone()],"has_value":object.clone()}]}]});
    let shapes = compile_shapes(&input, SemanticLimits::default()).unwrap();
    assert_eq!(shapes.profile, "cognivium-shape-core-5");
    assert!(
        validate_node(
            &shapes,
            ShapeTarget::Resource,
            &json!({"p":object}),
            SemanticLimits::default(),
            Deadline::unbounded()
        )
        .unwrap()
        .conforms
    );
}

#[test]
fn supported_fields_and_canonical_digest_are_stable_across_five_profiles() {
    let input = json!({"shapes":[{"shape_id":"s","target":"observation","closed":true,"ignored_properties":["meta"],"properties":[{
        "path":"p","min_count":1,"max_count":2,"datatype":"string","node_kind":"literal","min_length":1,"max_length":10,
        "min_inclusive":0,"max_inclusive":20,"in":["x"],"has_value":"x","message":"bounded message"}]}]});
    let current = compile_shapes(&input, SemanticLimits::default()).unwrap();
    assert_eq!(current.profile, "cognivium-shape-core-5");
    for profile in [
        ShapeProfile::Legacy,
        ShapeProfile::ExpandedValues,
        ShapeProfile::StrictFields,
        ShapeProfile::RdfProperties,
        ShapeProfile::RdfTerms,
    ] {
        let compiled =
            compile_shapes_for_profile(&input, SemanticLimits::default(), profile).unwrap();
        assert_eq!(compiled.digest, current.digest);
        assert_eq!(compiled.canonical_document, current.canonical_document);
    }
}

#[test]
fn invalid_field_planning_and_deadlines_refund_shared_memory() {
    let mut input = document();
    input["shapes"][0]["properties"][0]["max_lenght"] = json!(3);
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    assert_eq!(
        plan_shape_compilation(
            &input,
            SemanticLimits::default(),
            Deadline::unbounded(),
            &memory
        )
        .unwrap_err()
        .code,
        "UNSUPPORTED_SHAPE_FIELD"
    );
    assert_eq!(memory.usage().used, 0);
    assert_eq!(
        plan_shape_compilation(
            &input,
            SemanticLimits::default(),
            Deadline::after(std::time::Duration::ZERO),
            &memory
        )
        .unwrap_err()
        .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(memory.usage().used, 0);
    for profile in [ShapeProfile::Legacy, ShapeProfile::ExpandedValues] {
        let plan = plan_shape_compilation_for_profile(
            &input,
            SemanticLimits::default(),
            Deadline::unbounded(),
            &memory,
            profile,
        )
        .unwrap();
        let compiled = plan
            .execute(
                &input,
                SemanticLimits::default(),
                Deadline::unbounded(),
                &memory,
            )
            .unwrap();
        assert_eq!(compiled.compiled().profile, profile.as_str());
        drop(compiled);
        assert_eq!(memory.usage().used, 0);
    }
}
