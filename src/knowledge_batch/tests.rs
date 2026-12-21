use super::*;
use serde_json::json;
use std::collections::BTreeMap;
use std::time::Duration;

fn receipt(disposition: ObservationBatchDisposition) -> ObservationBatchReceipt {
    let mut request = request();
    request.disposition = disposition;
    let request_digest = hash(&request);
    let projection_digest = projection_digest(&[], deadline()).unwrap();
    let transaction_digest = transaction_digest(&request_digest, &projection_digest).unwrap();
    let committed = disposition == ObservationBatchDisposition::Committed;
    ObservationBatchReceipt {
        format_version: 1,
        tenant_id: "tenant".into(),
        batch_key: "batch-1".into(),
        request_digest,
        projection_digest,
        transaction_digest,
        disposition,
        commit_seq: 7,
        items: vec![IngestResponse {
            status: if committed {
                ObservationStatus::Committed
            } else {
                ObservationStatus::ReviewRequired
            },
            external_observation_id: "observation-1".into(),
            claim_ids: if committed {
                vec!["claim-1".into()]
            } else {
                vec![]
            },
            commit_seq: 7,
            violations: vec![],
            trace_id: "audit-1".into(),
            idempotent_replay: false,
        }],
        resources: vec![ManagedWriteResponse {
            id: "existing-projection".into(),
            version: 2,
            commit_seq: 3,
            trace_id: "older-audit".into(),
            idempotent_replay: true,
        }],
        idempotent_replay: false,
    }
}

fn checked(receipt: &ObservationBatchReceipt) -> Result<()> {
    validate_original_receipt("tenant", "batch-1", receipt, 10, deadline())
}

#[test]
fn original_receipts_preserve_uniform_disposition_empty_batches_and_old_resources() {
    for disposition in [
        ObservationBatchDisposition::Committed,
        ObservationBatchDisposition::ReviewRequired,
    ] {
        let mut original = receipt(disposition);
        checked(&original).unwrap();
        let preview = original_preview("tenant", "batch-1", &original, 10, deadline()).unwrap();
        assert_eq!(preview.commit_seq, 7);
        assert_eq!(preview.items[0].status, original.items[0].status);
        assert_eq!(preview.items[0].trace_id, original.items[0].trace_id);
        assert_eq!(original.resources[0].commit_seq, 3);
        assert!(original.resources[0].idempotent_replay);
        original.items.clear();
        original.resources.clear();
        checked(&original).unwrap();
    }
}

#[test]
fn original_receipt_identity_format_and_captured_storage_head_are_required() {
    let original = receipt(ObservationBatchDisposition::Committed);
    for change in [
        |r: &mut ObservationBatchReceipt| r.format_version = 2,
        |r: &mut ObservationBatchReceipt| r.tenant_id = "other".into(),
        |r: &mut ObservationBatchReceipt| r.batch_key = "other".into(),
        |r: &mut ObservationBatchReceipt| r.commit_seq = 0,
        |r: &mut ObservationBatchReceipt| r.commit_seq = 11,
        |r: &mut ObservationBatchReceipt| r.idempotent_replay = true,
    ] {
        let mut changed = original.clone();
        change(&mut changed);
        assert!(matches!(checked(&changed), Err(Error::Corruption { .. })));
    }
    assert!(validate_original_receipt("tenant", "batch-1", &original, 6, deadline()).is_err());
    assert!(validate_original_receipt("", "batch-1", &original, 10, deadline()).is_err());
}

#[test]
fn original_receipt_component_digests_must_match_the_transaction_digest() {
    let original = receipt(ObservationBatchDisposition::Committed);
    for change in [
        |r: &mut ObservationBatchReceipt| r.request_digest = "f".repeat(64),
        |r: &mut ObservationBatchReceipt| r.projection_digest = "f".repeat(64),
        |r: &mut ObservationBatchReceipt| r.transaction_digest = "f".repeat(64),
        |r: &mut ObservationBatchReceipt| r.request_digest = "F".repeat(64),
        |r: &mut ObservationBatchReceipt| r.projection_digest.clear(),
    ] {
        let mut changed = original.clone();
        change(&mut changed);
        assert!(matches!(checked(&changed), Err(Error::Corruption { .. })));
    }
}

#[test]
fn original_receipt_outcomes_cannot_mix_status_sequences_or_replay_flags() {
    let original = receipt(ObservationBatchDisposition::Committed);
    for change in [
        |r: &mut ObservationBatchReceipt| r.items[0].status = ObservationStatus::Rejected,
        |r: &mut ObservationBatchReceipt| r.items[0].status = ObservationStatus::Expired,
        |r: &mut ObservationBatchReceipt| r.items[0].status = ObservationStatus::ReviewRequired,
        |r: &mut ObservationBatchReceipt| r.items[0].commit_seq = 6,
        |r: &mut ObservationBatchReceipt| r.items[0].idempotent_replay = true,
        |r: &mut ObservationBatchReceipt| r.items[0].claim_ids.clear(),
        |r: &mut ObservationBatchReceipt| r.items[0].claim_ids.push("extra".into()),
        |r: &mut ObservationBatchReceipt| r.items[0].trace_id.clear(),
        |r: &mut ObservationBatchReceipt| r.resources[0].version = 0,
        |r: &mut ObservationBatchReceipt| r.resources[0].commit_seq = 0,
        |r: &mut ObservationBatchReceipt| r.resources[0].commit_seq = 8,
        |r: &mut ObservationBatchReceipt| r.resources[0].trace_id.clear(),
    ] {
        let mut changed = original.clone();
        change(&mut changed);
        assert!(matches!(checked(&changed), Err(Error::Corruption { .. })));
    }
    let mut pending = receipt(ObservationBatchDisposition::ReviewRequired);
    pending.items[0].claim_ids.push("unexpected-claim".into());
    assert!(checked(&pending).is_err());
}

#[test]
fn original_receipt_identifiers_are_bounded_and_unique_within_each_object_domain() {
    let original = receipt(ObservationBatchDisposition::Committed);
    for change in [
        |r: &mut ObservationBatchReceipt| r.items.push(r.items[0].clone()),
        |r: &mut ObservationBatchReceipt| {
            let mut next = r.items[0].clone();
            next.external_observation_id = "observation-2".into();
            r.items.push(next);
        },
        |r: &mut ObservationBatchReceipt| r.resources.push(r.resources[0].clone()),
        |r: &mut ObservationBatchReceipt| r.items[0].external_observation_id.clear(),
        |r: &mut ObservationBatchReceipt| r.items[0].claim_ids[0] = " ".into(),
        |r: &mut ObservationBatchReceipt| r.resources[0].id.clear(),
        |r: &mut ObservationBatchReceipt| {
            r.items[0].trace_id = "x".repeat(MAX_IDENTIFIER_BYTES + 1)
        },
        |r: &mut ObservationBatchReceipt| {
            r.items[0].claim_ids[0] = "x".repeat(MAX_IDENTIFIER_BYTES + 1)
        },
    ] {
        let mut changed = original.clone();
        change(&mut changed);
        assert!(matches!(checked(&changed), Err(Error::Corruption { .. })));
    }
    let mut distinct = original;
    let mut second = distinct.items[0].clone();
    second.external_observation_id = "observation-2".into();
    second.claim_ids = vec!["claim-2".into()];
    second.trace_id = "audit-2".into();
    distinct.items.push(second);
    checked(&distinct).unwrap();
}

#[test]
fn original_receipt_preview_obeys_the_shared_deadline_and_keeps_original_outcomes() {
    let original = receipt(ObservationBatchDisposition::ReviewRequired);
    let expired = Deadline::after(Duration::ZERO);
    assert!(matches!(
        validate_original_receipt("tenant", "batch-1", &original, 10, expired),
        Err(Error::DeadlineExceeded)
    ));
    assert!(matches!(
        original_preview("tenant", "batch-1", &original, 10, expired),
        Err(Error::DeadlineExceeded)
    ));
    let mut preview = original_preview("tenant", "batch-1", &original, 10, deadline()).unwrap();
    preview.items[0].status = ObservationStatus::Committed;
    let replay = original_preview("tenant", "batch-1", &original, 10, deadline()).unwrap();
    assert_eq!(replay.items[0].status, ObservationStatus::ReviewRequired);
    assert_eq!(replay.request_digest, original.request_digest);
    assert_eq!(
        replay.items[0].external_observation_id,
        original.items[0].external_observation_id
    );
    assert!(!original.idempotent_replay);
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(10))
}
fn input(object: TypedValue) -> ObservationInput {
    ObservationInput {
        subject: "urn:entity".into(),
        predicate: "urn:attribute".into(),
        object,
        valid_from: 0,
        valid_to: None,
        confidence: 0.1,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "s3://documents/source".into(),
            content_hash: "source-digest".into(),
            locator: "page:1".into(),
            trust: 1.0,
        },
        text: "source text".into(),
        embedding: vec![],
        context_hash: None,
        attributes: BTreeMap::from([("source".into(), json!({"page":1,"quote":"text"}))]),
    }
}
fn request() -> ObservationBatchRequest {
    ObservationBatchRequest {
        binding: BTreeMap::from([
            ("project".into(), json!("project-1")),
            ("database".into(), json!("db-1")),
            ("contract".into(), json!("contract-1")),
            ("snapshot".into(), json!("snapshot-1")),
        ]),
        disposition: ObservationBatchDisposition::ReviewRequired,
        actor: "agent:test".into(),
        reason: "checked facts".into(),
        items: vec![ObservationBatchItem {
            idempotency_key: "item-1".into(),
            input: input(TypedValue::Integer(0)),
        }],
    }
}
fn hash(request: &ObservationBatchRequest) -> String {
    request_digest("tenant", "batch-1", request, deadline()).unwrap()
}
fn projection() -> ObservationBatchResource {
    ObservationBatchResource {
        idempotency_key: "projection-1".into(),
        request: ResourceWriteRequest {
            id: Some("projection-1".into()),
            payload: ResourcePayload::Resource {
                iri: "urn:projection".into(),
                types: vec!["urn:projection-type".into()],
                scope: "project-1".into(),
            },
            attributes: BTreeMap::from([("value".into(), json!(false))]),
            expected_version: None,
        },
    }
}

#[test]
fn canonical_views_preserve_all_input_fields_and_scalar_types() {
    for object in [
        TypedValue::String("zero".into()),
        TypedValue::Integer(0),
        TypedValue::Float(0.0),
        TypedValue::Boolean(false),
        TypedValue::Resource("urn:target".into()),
        TypedValue::Json(json!({"nested":[0,false,null]})),
    ] {
        let input = input(object);
        assert_eq!(
            serde_json::to_value(CanonicalInput::from(&input)).unwrap(),
            serde_json::to_value(&input).unwrap()
        );
    }
    let request = request();
    assert_eq!(
        serde_json::to_value(CanonicalRequest::from(&request)).unwrap(),
        serde_json::to_value(&request).unwrap()
    );
}

#[test]
fn arbitrary_json_object_order_is_canonical_at_every_nested_level() {
    let a: Value = serde_json::from_str(r#"{"z":{"b":false,"a":0},"a":[{"y":1,"x":2}]}"#).unwrap();
    let b: Value = serde_json::from_str(r#"{"a":[{"x":2,"y":1}],"z":{"a":0,"b":false}}"#).unwrap();
    let encoded = serde_json::to_string(&CanonicalValue(&a)).unwrap();
    assert_eq!(encoded, r#"{"a":[{"x":2,"y":1}],"z":{"a":0,"b":false}}"#);
    assert_eq!(encoded, serde_json::to_string(&CanonicalValue(&b)).unwrap());
    let mut first = request();
    first.items[0].input.object = TypedValue::Json(a.clone());
    first.binding.insert("nested".into(), a);
    let mut second = first.clone();
    second.items[0].input.object = TypedValue::Json(b.clone());
    second.binding.insert("nested".into(), b);
    assert_eq!(hash(&first), hash(&second));
}

#[test]
fn tenant_key_binding_actor_disposition_and_input_are_all_bound() {
    let baseline = request();
    let expected = hash(&baseline);
    assert_ne!(
        expected,
        request_digest("other", "batch-1", &baseline, deadline()).unwrap()
    );
    assert_ne!(
        expected,
        request_digest("tenant", "other", &baseline, deadline()).unwrap()
    );
    for field in ["project", "database", "contract", "snapshot"] {
        let mut next = baseline.clone();
        next.binding.insert(field.into(), json!("changed"));
        assert_ne!(expected, hash(&next));
    }
    let mut next = baseline.clone();
    next.actor.push('x');
    assert_ne!(expected, hash(&next));
    let mut next = baseline.clone();
    next.reason.push('x');
    assert_ne!(expected, hash(&next));
    let mut next = baseline.clone();
    next.disposition = ObservationBatchDisposition::Committed;
    assert_ne!(expected, hash(&next));
    let mut next = baseline.clone();
    next.items[0].input.text.push('x');
    assert_ne!(expected, hash(&next));
    let mut next = baseline;
    next.items[0]
        .input
        .attributes
        .insert("source".into(), json!({"page":2}));
    assert_ne!(expected, hash(&next));
}

#[test]
fn ordered_items_arrays_false_zero_and_typed_numeric_forms_do_not_collapse() {
    let mut baseline = request();
    let mut item = baseline.items[0].clone();
    item.idempotency_key = "item-2".into();
    baseline.items.push(item);
    let mut reversed = baseline.clone();
    reversed.items.reverse();
    assert_ne!(hash(&baseline), hash(&reversed));
    let mut hashes = BTreeSet::new();
    for value in [
        TypedValue::Integer(0),
        TypedValue::Float(0.0),
        TypedValue::Boolean(false),
        TypedValue::String("0".into()),
        TypedValue::Json(json!([false, 0])),
        TypedValue::Json(json!([0, false])),
    ] {
        let mut next = request();
        next.items[0].input.object = value;
        assert!(hashes.insert(hash(&next)));
    }
}

#[test]
fn stream_hash_matches_independent_bytes_and_exact_encoding_limits() {
    let value = "甲\n\"\\";
    let expected_bytes = b"\"\xe7\x94\xb2\\n\\\"\\\\\"";
    assert_eq!(serde_json::to_vec(value).unwrap(), expected_bytes);
    let mut reference = blake3::Hasher::new();
    reference.update(REQUEST_DOMAIN);
    reference.update(expected_bytes);
    assert_eq!(
        digest(REQUEST_DOMAIN, &value, expected_bytes.len(), deadline()).unwrap(),
        reference.finalize().to_hex().to_string()
    );
    assert!(matches!(
        digest(REQUEST_DOMAIN, &value, expected_bytes.len() - 1, deadline()),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn json_depth_limit_is_checked_before_recursive_serialization() {
    let mut request = request();
    let mut value = json!(0);
    for _ in 0..64 {
        value = json!([value]);
    }
    request.binding.insert("nested".into(), value.clone());
    assert!(request_digest("tenant", "key", &request, deadline()).is_ok());
    request.binding.insert("nested".into(), json!([value]));
    assert!(matches!(
        request_digest("tenant", "key", &request, deadline()),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn non_finite_values_cannot_hash_as_json_null() {
    for field in [0, 1, 2, 3] {
        let mut request = request();
        match field {
            0 => request.items[0].input.confidence = f32::NAN,
            1 => request.items[0].input.evidence.trust = f32::INFINITY,
            2 => request.items[0].input.embedding = vec![f32::NEG_INFINITY],
            _ => request.items[0].input.object = TypedValue::Float(f64::NAN),
        }
        assert!(matches!(
            request_digest("tenant", "key", &request, deadline()),
            Err(Error::InvalidInput(_))
        ));
    }
}

#[test]
fn explicit_empty_batch_is_not_a_missing_or_null_items_field() {
    let mut request = request();
    request.items.clear();
    assert_eq!(hash(&request).len(), 64);
    let mut wire = serde_json::to_value(&request).unwrap();
    wire.as_object_mut().unwrap().remove("items");
    assert!(serde_json::from_value::<ObservationBatchRequest>(wire.clone()).is_err());
    wire["items"] = Value::Null;
    assert!(serde_json::from_value::<ObservationBatchRequest>(wire.clone()).is_err());
    wire["items"] = json!([]);
    wire["invented"] = json!(true);
    assert!(serde_json::from_value::<ObservationBatchRequest>(wire).is_err());
}

#[test]
fn duplicate_or_missing_item_identities_are_rejected() {
    let mut request = request();
    request.items.push(request.items[0].clone());
    assert!(request_digest("tenant", "key", &request, deadline()).is_err());
    request.items.pop();
    request.items[0].idempotency_key.clear();
    assert!(request_digest("tenant", "key", &request, deadline()).is_err());
    assert!(request_digest("tenant", "", &request, deadline()).is_err());
}

#[test]
fn projection_identity_binds_reuse_key_id_payload_and_attributes() {
    let resource = projection();
    let expected = projection_digest(std::slice::from_ref(&resource), deadline()).unwrap();
    let mut next = resource.clone();
    next.idempotency_key.push('x');
    assert_ne!(expected, projection_digest(&[next], deadline()).unwrap());
    let mut next = resource.clone();
    next.request.id = Some("other".into());
    assert_ne!(expected, projection_digest(&[next], deadline()).unwrap());
    let mut next = resource.clone();
    next.request.attributes.insert("value".into(), json!(0));
    assert_ne!(expected, projection_digest(&[next], deadline()).unwrap());
    let mut next = resource.clone();
    next.request.expected_version = Some(1);
    assert_ne!(
        expected,
        projection_digest(std::slice::from_ref(&next), deadline()).unwrap()
    );
    next.request.expected_version = Some(0);
    assert!(projection_digest(&[next], deadline()).is_err());
    let mut next = resource;
    next.request.id = None;
    assert!(projection_digest(&[next], deadline()).is_err());
}

#[test]
fn final_identity_cannot_replay_only_one_component_or_swap_components() {
    let request = hash(&request());
    let projections = projection_digest(&[projection()], deadline()).unwrap();
    let combined = transaction_digest(&request, &projections).unwrap();
    assert_ne!(combined, request);
    assert_ne!(combined, projections);
    assert_ne!(
        combined,
        transaction_digest(&projections, &request).unwrap()
    );
    assert!(transaction_digest(&request.to_uppercase(), &projections).is_err());
    assert!(transaction_digest("not a digest", &projections).is_err());
}

#[test]
fn one_shared_expired_deadline_stops_input_and_projection_preparation() {
    assert!(matches!(
        request_digest("tenant", "key", &request(), Deadline::after(Duration::ZERO)),
        Err(Error::DeadlineExceeded)
    ));
    assert!(matches!(
        projection_digest(&[], Deadline::after(Duration::ZERO)),
        Err(Error::DeadlineExceeded)
    ));
}
