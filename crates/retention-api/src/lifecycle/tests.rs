use super::*;

#[test]
fn lifecycle_metadata_preserves_canonical_fields_and_u64_precision() {
    let metadata = RetentionGenerationMetadata {
        generation: u64::MAX,
        state: RetentionLifecycleState::Retired,
        target_seq: 1,
        base_seq: 2,
        delta_seq: 3,
        artifact_bytes: Some(u64::MAX),
        activated_at: Some(4),
        retired_at: Some(5),
        reclaimed_at: None,
        has_failure: false,
    };
    let wire = serde_json::to_string(&metadata).unwrap();
    assert_eq!(
        wire,
        r#"{"generation":18446744073709551615,"state":"retired","target_seq":1,"base_seq":2,"delta_seq":3,"artifact_bytes":18446744073709551615,"activated_at":4,"retired_at":5,"reclaimed_at":null,"has_failure":false}"#
    );
    assert_eq!(
        serde_json::from_str::<RetentionGenerationMetadata>(&wire).unwrap(),
        metadata
    );
    for (state, name) in [
        (RetentionLifecycleState::Building, "building"),
        (RetentionLifecycleState::Ready, "ready"),
        (RetentionLifecycleState::Active, "active"),
        (RetentionLifecycleState::Retired, "retired"),
        (RetentionLifecycleState::Reclaimed, "reclaimed"),
        (RetentionLifecycleState::Failed, "failed"),
    ] {
        assert_eq!(serde_json::to_value(state).unwrap(), name);
    }
}

#[test]
fn continuation_wire_has_fixed_decoded_shape_and_bounded_canonical_json() {
    let position = RetentionCatalogContinuation {
        version: RETENTION_CONTINUATION_VERSION,
        catalog_epoch: [255; 16],
        revision: u64::MAX,
        after_generation: u64::MAX,
        state: Some(RetentionLifecycleState::Reclaimed),
        authentication: [255; 32],
    };
    let wire = serde_json::to_vec(&position).unwrap();
    assert!(wire.len() <= MAX_RETENTION_CONTINUATION_JSON_BYTES);
    assert_eq!(
        serde_json::from_slice::<RetentionCatalogContinuation>(&wire).unwrap(),
        position
    );
    let mut value = serde_json::to_value(position).unwrap();
    value["unknown"] = serde_json::json!(true);
    assert!(serde_json::from_value::<RetentionCatalogContinuation>(value).is_err());
    for length in [31, 33] {
        let mut value = serde_json::to_value(position).unwrap();
        value["authentication"] = serde_json::json!(vec![0; length]);
        assert!(serde_json::from_value::<RetentionCatalogContinuation>(value).is_err());
    }
}
