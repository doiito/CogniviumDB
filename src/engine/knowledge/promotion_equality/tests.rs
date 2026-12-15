use super::*;
use crate::model::{ObservationQuarantine, ObservationStatus};
use serde_json::json;
use std::time::Duration;

fn observation() -> Observation {
    let mut input = crate::engine::tests::input();
    input.object = TypedValue::Json(json!({"z": [null, true, 0, 0.0, "中文"], "a": {"k": 1}}));
    input.valid_from = -1;
    input.valid_to = Some(123);
    input.evidence.artifact_id = Some("artifact:one".into());
    input.context_hash = Some("context:one".into());
    input.embedding = vec![0.0, 1.0];
    input
        .attributes
        .insert("nested".into(), json!({"x": [1, "二"]}));
    Observation {
        id: "observation:one".into(),
        tenant_id: "tenant-a".into(),
        idempotency_key: "first".into(),
        status: ObservationStatus::ReviewRequired,
        input,
        violations: vec![GateViolation {
            rule_id: "rule".into(),
            rule_version: 1,
            reason_code: "REVIEW".into(),
            message: "原因".into(),
        }],
        created_at: -100,
        commit_seq: 7,
        artifact_ref: Some(ArtifactEvidenceRef {
            artifact_id: "artifact:one".into(),
            artifact_version: 3,
            artifact_system_from: 2,
        }),
        quarantine: Some(ObservationQuarantine {
            retention_class: "review".into(),
            expires_at: 500,
            policy_version: 1,
        }),
    }
}

fn original_equal(a: &Observation, b: &Observation) -> bool {
    a.input == b.input
        && a.violations == b.violations
        && a.created_at == b.created_at
        && a.artifact_ref == b.artifact_ref
}

fn capture(value: &Observation) -> PromotionEquality {
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let result = PromotionEquality::capture(value, &memory, None).unwrap();
    assert_eq!(memory.usage().used, 0);
    result
}

fn agrees_with_original(a: &Observation, b: &Observation) {
    assert_eq!(capture(a).agrees(capture(b)), original_equal(a, b));
}

#[test]
fn every_original_field_mutation_changes_the_projection() {
    type Mutation = (&'static str, fn(&mut Observation));
    let mutations: &[Mutation] = &[
        ("subject", |o| o.input.subject.push('x')),
        ("predicate", |o| o.input.predicate.push('x')),
        ("object", |o| o.input.object = TypedValue::Boolean(false)),
        ("valid_from", |o| o.input.valid_from += 1),
        ("valid_to", |o| o.input.valid_to = Some(124)),
        ("confidence", |o| o.input.confidence = 0.25),
        ("evidence.artifact_id", |o| {
            o.input.evidence.artifact_id = None
        }),
        ("evidence.artifact_uri", |o| {
            o.input.evidence.artifact_uri.push('x')
        }),
        ("evidence.content_hash", |o| {
            o.input.evidence.content_hash.push('x')
        }),
        ("evidence.locator", |o| o.input.evidence.locator.push('x')),
        ("evidence.trust", |o| o.input.evidence.trust = 0.25),
        ("text", |o| o.input.text.push('文')),
        ("embedding", |o| o.input.embedding.push(2.0)),
        ("context_hash", |o| o.input.context_hash = None),
        ("attributes", |o| {
            o.input
                .attributes
                .insert("nested".into(), json!({"x": [1, "三"]}));
        }),
        ("violation.rule_id", |o| o.violations[0].rule_id.push('x')),
        ("violation.rule_version", |o| {
            o.violations[0].rule_version += 1
        }),
        ("violation.reason_code", |o| {
            o.violations[0].reason_code.push('x')
        }),
        ("violation.message", |o| o.violations[0].message.push('x')),
        ("violation.count", |o| o.violations.clear()),
        ("created_at", |o| o.created_at += 1),
        ("artifact_ref.artifact_id", |o| {
            o.artifact_ref.as_mut().unwrap().artifact_id.push('x')
        }),
        ("artifact_ref.version", |o| {
            o.artifact_ref.as_mut().unwrap().artifact_version += 1
        }),
        ("artifact_ref.from", |o| {
            o.artifact_ref.as_mut().unwrap().artifact_system_from += 1
        }),
        ("artifact_ref.none", |o| o.artifact_ref = None),
    ];
    let original = observation();
    let proof = capture(&original);
    for (name, mutate) in mutations {
        let mut changed = original.clone();
        mutate(&mut changed);
        assert!(
            !original_equal(&original, &changed),
            "ineffective mutation {name}"
        );
        assert!(!proof.agrees(capture(&changed)), "missed field {name}");
    }
}

#[test]
fn excluded_identity_status_and_idempotency_fields_are_checked_elsewhere() {
    let original = observation();
    let mut changed = original.clone();
    changed.id.push('x');
    changed.tenant_id.push('x');
    changed.idempotency_key.push('x');
    changed.status = ObservationStatus::Committed;
    changed.commit_seq += 1;
    changed.quarantine = None;
    assert!(original_equal(&original, &changed));
    agrees_with_original(&original, &changed);
}

#[test]
fn typed_variants_and_json_numeric_classes_match_the_old_comparison() {
    let values = vec![
        TypedValue::String("0".into()),
        TypedValue::Resource("0".into()),
        TypedValue::Integer(0),
        TypedValue::Float(0.0),
        TypedValue::Float(-0.0),
        TypedValue::Boolean(false),
        TypedValue::Json(json!(0)),
        TypedValue::Json(json!(0.0)),
        TypedValue::Json(json!(-0.0)),
        TypedValue::Integer(1.0_f64.to_bits() as i64),
        TypedValue::Float(1.0),
        TypedValue::Json(json!(1.0_f64.to_bits())),
        TypedValue::Json(json!(1.0)),
        TypedValue::Integer(i64::MAX),
        TypedValue::Json(json!(u64::MAX)),
        TypedValue::Json(json!(-1)),
        TypedValue::Json(Value::Null),
    ];
    for a in &values {
        for b in &values {
            let mut left = observation();
            left.input.object = a.clone();
            let mut right = observation();
            right.input.object = b.clone();
            agrees_with_original(&left, &right);
        }
    }
}

#[test]
fn signed_zero_is_normalized_in_all_float_positions() {
    let mut a = observation();
    a.input.confidence = 0.0;
    a.input.evidence.trust = 0.0;
    a.input.embedding = vec![0.0];
    a.input.object = TypedValue::Float(0.0);
    let mut b = a.clone();
    b.input.confidence = -0.0;
    b.input.evidence.trust = -0.0;
    b.input.embedding[0] = -0.0;
    b.input.object = TypedValue::Float(-0.0);
    assert!(original_equal(&a, &b));
    agrees_with_original(&a, &b);
    a.input.attributes.insert("zero".into(), json!(0.0));
    b.input.attributes.insert("zero".into(), json!(-0.0));
    agrees_with_original(&a, &b);
}

#[test]
fn nan_never_becomes_equal_because_digest_equality_is_reflexive() {
    let mut a = observation();
    a.input.object = TypedValue::Float(f64::NAN);
    assert!(!original_equal(&a, &a));
    assert!(!capture(&a).agrees(capture(&a)));
    for mutate in [
        (|o: &mut Observation| o.input.confidence = f32::NAN) as fn(&mut Observation),
        |o| o.input.evidence.trust = f32::NAN,
        |o| o.input.embedding.push(f32::NAN),
    ] {
        let mut b = observation();
        mutate(&mut b);
        agrees_with_original(&b, &b);
    }
    let mut infinity = observation();
    infinity.input.object = TypedValue::Float(f64::INFINITY);
    agrees_with_original(&infinity, &infinity);
}

#[test]
fn object_insertion_order_is_irrelevant_and_array_order_is_significant() {
    let mut a = observation();
    let mut b = observation();
    a.input.object = TypedValue::Json(serde_json::from_str(r#"{"a":1,"z":["文",2]}"#).unwrap());
    b.input.object = TypedValue::Json(serde_json::from_str(r#"{"z":["文",2],"a":1}"#).unwrap());
    assert!(original_equal(&a, &b));
    agrees_with_original(&a, &b);
    b.input.object = TypedValue::Json(json!({"a":1,"z":[2,"文"]}));
    assert!(!original_equal(&a, &b));
    agrees_with_original(&a, &b);
}

#[test]
fn length_and_option_domains_preserve_unicode_and_empty_distinctions() {
    let mut a = observation();
    let mut b = observation();
    a.input.subject = "ab".into();
    a.input.predicate = "c".into();
    b.input.subject = "a".into();
    b.input.predicate = "bc".into();
    agrees_with_original(&a, &b);
    a.input.context_hash = None;
    b = a.clone();
    b.input.context_hash = Some(String::new());
    agrees_with_original(&a, &b);
    a = observation();
    b = a.clone();
    a.input.text = "é".into();
    b.input.text = "e\u{301}".into();
    agrees_with_original(&a, &b);
    a.input.object = TypedValue::Json(json!(null));
    b = a.clone();
    b.input.object = TypedValue::Json(json!([]));
    agrees_with_original(&a, &b);
}

fn wide_observation() -> Observation {
    let mut value = observation();
    value.input.object = TypedValue::Json(Value::Array(
        (0..257).map(|n| json!({"n": n, "v": [n]})).collect(),
    ));
    value
}

#[test]
fn zero_short_exact_and_competing_parent_allowances_refund_after_use() {
    let value = wide_observation();
    let measuring = SharedMemoryBudget::new(64 * 1024 * 1024);
    PromotionEquality::capture(&value, &measuring, None).unwrap();
    let peak = measuring.usage().peak;
    assert!(peak > 0);
    assert_eq!(measuring.usage().used, 0);
    for limit in [0, peak - 1] {
        let parent = SharedMemoryBudget::new(limit);
        assert!(matches!(
            PromotionEquality::capture(&value, &parent, None),
            Err(Error::Backpressure { .. })
        ));
        assert_eq!(parent.usage().used, 0);
    }
    let parent = SharedMemoryBudget::new(peak);
    PromotionEquality::capture(&value, &parent, None).unwrap();
    assert_eq!(parent.usage().peak, peak);
    assert_eq!(parent.usage().used, 0);
    let held = parent.reserve(1).unwrap();
    let child = parent.child(peak);
    assert!(matches!(
        PromotionEquality::capture(&value, &child, None),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(child.usage().used, 0);
    assert_eq!(parent.usage().used, 1);
    drop(held);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn expired_original_deadline_is_not_replaced_by_a_new_clock() {
    let value = wide_observation();
    let parent = SharedMemoryBudget::new(64 * 1024 * 1024);
    let deadline = Deadline::after(Duration::ZERO);
    assert!(matches!(
        PromotionEquality::capture(&value, &parent, Some(deadline)),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(parent.usage().used, 0);
    assert_eq!(parent.usage().peak, 0);
}

#[test]
fn deep_json_traversal_uses_owned_heap_frames_instead_of_recursive_calls() {
    let mut nested = Value::Bool(true);
    for _ in 0..4096 {
        nested = Value::Array(vec![nested]);
    }
    let mut value = observation();
    value.input.object = TypedValue::Json(nested);
    let proof = capture(&value);
    assert!(proof.agrees(capture(&value)));
    // The fixture itself has recursive Drop; dismantle it iteratively as well.
    let TypedValue::Json(mut nested) =
        std::mem::replace(&mut value.input.object, TypedValue::Boolean(false))
    else {
        unreachable!()
    };
    while let Value::Array(mut children) = nested {
        nested = children.pop().unwrap();
    }
}

#[test]
fn workspace_reallocation_retains_old_charge_and_unwind_drops_data_before_owner() {
    struct OnDrop(SharedMemoryBudget);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            assert!(self.0.usage().used > 0);
        }
    }
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let mut workspace = Workspace::new();
    workspace.push(OnDrop(parent.clone()), &parent).unwrap();
    let old = workspace.owned_bytes();
    workspace.reserve(100, &parent).unwrap();
    assert!(parent.usage().peak >= old + workspace.owned_bytes());
    assert_eq!(parent.usage().used, workspace.owned_bytes());
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _owned = workspace;
        panic!("cancel equality traversal");
    }));
    assert!(outcome.is_err());
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn unsorted_object_iterator_pays_for_sorting_and_retains_the_same_encoding() {
    fn object_digest(values: &[(&str, Value)], memory: &SharedMemoryBudget) -> Result<[u8; 32]> {
        let mut encoder = Encoder {
            hash: blake3::Hasher::new(),
            stack: Workspace::new(),
            memory,
            deadline: None,
            reflexive: true,
            lexical_json_numbers: json_number::uses_lexical_equality(),
        };
        encoder.object(values.iter().map(|(key, value)| (*key, value)))?;
        // Drain the same queued key/value stream used by Value::Object.
        while let Some(frame) = encoder.stack.pop() {
            match frame {
                Frame::Key(key) => encoder.text(30, key)?,
                Frame::Value(value) => encoder.json(value)?,
            }
        }
        Ok(*encoder.hash.finalize().as_bytes())
    }
    let sorted = [
        ("a", json!([1, "文"])),
        ("b", json!({"x": true})),
        ("c", json!(null)),
    ];
    let reversed = [sorted[2].clone(), sorted[1].clone(), sorted[0].clone()];
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let expected = object_digest(&sorted, &memory).unwrap();
    let sorted_peak = memory.usage().peak;
    let unordered_memory = SharedMemoryBudget::new(1024 * 1024);
    assert_eq!(
        object_digest(&reversed, &unordered_memory).unwrap(),
        expected
    );
    let unordered_peak = unordered_memory.usage().peak;
    assert!(unordered_peak > sorted_peak);
    assert_eq!(unordered_memory.usage().used, 0);
    let short = SharedMemoryBudget::new(unordered_peak - 1);
    assert!(matches!(
        object_digest(&reversed, &short),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(short.usage().used, 0);
    let exact = SharedMemoryBudget::new(unordered_peak);
    assert_eq!(object_digest(&reversed, &exact).unwrap(), expected);
    assert_eq!(exact.usage().used, 0);
}

#[test]
fn json_number_feature_unification_preserves_original_equality() {
    for (left, right) in [
        ("0.0", "-0.0"),
        ("1.0", "1.00"),
        ("18446744073709551616", "18446744073709551617"),
        ("1e0", "1.0"),
    ] {
        let mut a = observation();
        let mut b = a.clone();
        a.input.object = TypedValue::Json(serde_json::from_str(left).unwrap());
        b.input.object = TypedValue::Json(serde_json::from_str(right).unwrap());
        // The oracle is the original model comparison in the actually linked
        // serde_json configuration, including an externally unified feature.
        assert_eq!(
            capture(&a).agrees(capture(&b)),
            original_equal(&a, &b),
            "private projection must preserve original JSON Number equality for {left}/{right}"
        );
    }
}

#[test]
fn raw_number_text_matrix_and_large_scalar_keep_original_equality_and_fixed_workspace() {
    let mut values = Vec::new();
    for text in [
        "0",
        "-0",
        "0.0",
        "-0.0",
        "1",
        "1.0",
        "1.00",
        "1e0",
        "18446744073709551616",
        "18446744073709551617",
        "1e300",
        "1e9999",
    ] {
        match serde_json::from_str::<Value>(text) {
            Ok(value) => values.push(value),
            Err(_) => assert!(!json_number::uses_lexical_equality()),
        }
    }
    assert!(values.len() >= 11);
    for left in &values {
        for right in &values {
            let mut a = observation();
            let mut b = a.clone();
            a.input.object = TypedValue::Json(left.clone());
            b.input.object = TypedValue::Json(right.clone());
            agrees_with_original(&a, &b);
        }
    }

    let mut small = observation();
    small.input.object = TypedValue::Json(serde_json::from_str("1.0").unwrap());
    let mut large = small.clone();
    let text = format!("1.{}1", "0".repeat(130 * 1024));
    large.input.object = TypedValue::Json(serde_json::from_str(&text).unwrap());
    let first = SharedMemoryBudget::new(1024 * 1024);
    PromotionEquality::capture(&small, &first, None).unwrap();
    let second = SharedMemoryBudget::new(1024 * 1024);
    PromotionEquality::capture(&large, &second, None).unwrap();
    assert_eq!(first.usage().peak, second.usage().peak);
    assert_eq!(first.usage().used, 0);
    assert_eq!(second.usage().used, 0);
    agrees_with_original(&small, &large);
}
