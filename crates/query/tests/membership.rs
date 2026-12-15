use cognivium_query::compile;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn bind(rhs: &str, items: Value) -> Result<Value, String> {
    let query = format!("MATCH (r:Resource) WHERE r.attr.key IN {rhs} RETURN r.id LIMIT 5");
    compile(&query, &BTreeMap::from([("items".into(), items)]), 0, 0, 10)
        .map(|(bound, _)| bound.predicates[0].value.clone())
        .map_err(|error| error.code.to_string())
}

#[test]
fn membership_binds_literal_and_parameter_lists_without_duplicates_or_null() {
    assert_eq!(
        bind("['red', $items, 7, 'red']", json!("blue")).unwrap(),
        json!(["red", "blue", 7])
    );
    assert_eq!(
        bind("$items", json!([null, false, 7, "7", false])).unwrap(),
        json!([false, 7, "7"])
    );
    assert_eq!(bind("[]", Value::Null).unwrap(), json!([]));
}

#[test]
fn membership_rejects_nonlists_nested_values_and_inputs_over_budget() {
    for value in [
        json!("red"),
        json!({"k": 1}),
        json!([[2]]),
        json!([{"k": 1}]),
    ] {
        assert_eq!(bind("$items", value).unwrap_err(), "PARAMETER_TYPE");
    }
    assert!(bind("$items", json!(vec![1; 256])).is_ok());
    assert_eq!(
        bind("$items", json!(vec![1; 257])).unwrap_err(),
        "QUERY_TOO_COMPLEX"
    );
    assert!(bind("$items", json!(["x".repeat(65536)])).is_ok());
    assert_eq!(
        bind("$items", json!(["x".repeat(65537)])).unwrap_err(),
        "QUERY_TOO_COMPLEX"
    );
    assert_eq!(
        bind("$missing", Value::Null).unwrap_err(),
        "MISSING_PARAMETER"
    );
}

#[test]
fn membership_terms_share_the_query_budget_and_use_fixed_field_types() {
    let filter = "MATCH (c:Claim) WHERE c.subject IN $a AND c.predicate IN $b RETURN c.id";
    let mut params = BTreeMap::from([
        ("a".into(), json!(vec!["x"; 128])),
        ("b".into(), json!(vec!["y"; 128])),
    ]);
    let (query, _) = compile(filter, &params, 1, 0, 10).unwrap();
    let manifest = query.authorization_plan().unwrap();
    let fields = manifest.targets()[0].fields();
    assert!(fields.contains(&"subject".to_string()) && fields.contains(&"predicate".to_string()));
    params.insert("b".into(), json!(vec!["y"; 129]));
    assert_eq!(
        compile(filter, &params, 1, 0, 10).unwrap_err().code,
        "QUERY_TOO_COMPLEX"
    );
    params.insert("b".into(), json!([1]));
    assert_eq!(
        compile(filter, &params, 1, 0, 10).unwrap_err().code,
        "PARAMETER_TYPE"
    );
    assert_eq!(
        bind("[true, NULL, -7, false, -9223372036854775808]", Value::Null).unwrap(),
        json!([true, -7, false, i64::MIN])
    );
}
