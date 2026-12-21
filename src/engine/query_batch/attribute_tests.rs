use super::*;

fn bound(text: &str) -> BoundQuery {
    cognivium_query::compile(text, &BTreeMap::new(), 1, 1, 100)
        .unwrap()
        .0
}

#[test]
fn typed_attributes_are_nullable_stable_and_preserve_default_json() {
    use arrow_array::{BooleanArray, Float64Array, Int64Array, StringArray, UInt64Array};
    let q = bound(
        "MATCH (r:Resource) RETURN r.attr.n, r.attr.b, r.attr.t, r.attr.u, r.attr.f, r.attr.raw",
    );
    let legacy = QueryBatchSchema::from_bound(&q).unwrap();
    assert!(
        legacy
            .schema()
            .fields()
            .iter()
            .all(|c| c.data_type() == &DataType::LargeBinary)
    );
    let types = BTreeMap::from([
        ("attr.n".into(), DataType::Int64),
        ("attr.b".into(), DataType::Boolean),
        ("attr.t".into(), DataType::Utf8),
        ("attr.u".into(), DataType::UInt64),
        ("attr.f".into(), DataType::Float64),
    ]);
    let schema = QueryBatchSchema::with_attributes(&q, &types).unwrap();
    let first = schema
        .encode(&[
            serde_json::json!({
                "attr.n":i64::MIN, "attr.b":true,"attr.t":"中文","attr.u":u64::MAX, "attr.f":0.5,
                "attr.raw":[1,2]
            }),
            serde_json::json!({"attr.n":null}),
        ])
        .unwrap();
    assert_eq!(
        first
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        i64::MIN
    );
    assert!(
        first
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0)
    );
    assert_eq!(
        first
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "中文"
    );
    assert_eq!(
        first
            .column(3)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        u64::MAX
    );
    assert_eq!(
        first
            .column(4)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        0.5
    );
    assert_eq!(first.column(5).data_type(), &DataType::LargeBinary);
    assert!(first.columns().iter().all(|column| column.is_null(1)));
    assert_eq!(schema.encode(&[]).unwrap().schema(), first.schema());
    for row in [
        serde_json::json!({"attr.n":u64::MAX}),
        serde_json::json!({"attr.u":-1}),
        serde_json::json!({"attr.f":9007199254740993u64}),
        serde_json::json!({"attr.f":-9007199254740993i64}),
        serde_json::json!({"attr.b":"true"}),
        serde_json::json!({"attr.t":{"x":1}}),
    ] {
        assert!(matches!(schema.encode(&[row]), Err(Error::InvalidInput(_))));
    }
}

#[test]
fn typed_attributes_validate_the_bound_output_not_a_field_suffix() {
    let q =
        bound("MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, c.attr.level, r.attr.level");
    let schema = QueryBatchSchema::with_attributes(
        &q,
        &BTreeMap::from([
            ("c.attr.level".into(), DataType::Int64),
            ("r.attr.level".into(), DataType::Utf8),
        ]),
    )
    .unwrap();
    assert_eq!(schema.schema().field(1).data_type(), &DataType::Int64);
    assert_eq!(schema.schema().field(2).data_type(), &DataType::Utf8);
    for (name, ty) in [
        ("attr.level", DataType::Int64),
        ("c.id", DataType::Utf8),
        ("r.attr.level", DataType::Binary),
        ("r.attr.missing", DataType::Boolean),
    ] {
        assert!(matches!(
            QueryBatchSchema::with_attributes(&q, &BTreeMap::from([(name.into(), ty)])),
            Err(Error::InvalidInput(_))
        ));
    }
}
