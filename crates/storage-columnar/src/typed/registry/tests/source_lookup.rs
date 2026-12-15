use super::*;
use crate::ColumnCodecRegistry;

fn registry() -> TypedProjectionRegistry {
    let mut registry = TypedProjectionRegistry::new();
    registry.register_projector(Arc::new(Projector)).unwrap();
    registry
}

fn ranged(id: u32, name: &str, low: u32, high: u32) -> TypedProjectionSchema {
    TypedProjectionSchema::new(
        id,
        1,
        1,
        Projector.key(),
        name,
        low,
        high,
        vec![TypedField {
            field_id: 1,
            name: "name".into(),
            kind: TypedValueKind::Utf8String,
            nullable: false,
            max_value_bytes: 16,
        }],
    )
    .unwrap()
}

fn compare_lookup(registry: &TypedProjectionRegistry, name: &str, version: u32) -> (usize, usize) {
    let mut linear = 0;
    let expected = registry.schemas.values().find(|schema| {
        linear += 1;
        schema.accepts(name, version)
    });
    let mut indexed = 0;
    let measured = registry.find_source(|schema| {
        indexed += 1;
        compare_source(schema, name, version, version)
    });
    let actual = registry.schema_for(name, version);
    assert_eq!(actual, expected);
    assert_eq!(measured, expected);
    if let Some(schema) = actual {
        assert!(Arc::ptr_eq(schema, expected.unwrap()));
    }
    (linear, indexed)
}

#[test]
fn full_directory_matches_identity_scan_for_all_boundaries_gaps_and_misses() {
    let mut registry = registry();
    assert_eq!(compare_lookup(&registry, "measure", 1), (0, 0));
    for n in 0..MAX_SCHEMAS as u32 {
        // Coprime stride puts the source order and identity order out of sync.
        let i = (n * 1031) % MAX_SCHEMAS as u32;
        registry
            .register_schema(ranged(n + 1, "measure", 3 * i + 1, 3 * i + 2))
            .unwrap();
    }
    let mut total_linear = 0;
    let mut total_indexed = 0;
    let mut peak_indexed = 0;
    let mut lookups = 0;
    for version in (0..=3 * MAX_SCHEMAS as u32).chain([u32::MAX]) {
        let (linear, indexed) = compare_lookup(&registry, "measure", version);
        total_linear += linear;
        total_indexed += indexed;
        peak_indexed = peak_indexed.max(indexed);
        lookups += 1;
    }
    assert!(peak_indexed <= 14);
    assert_eq!(registry.by_source.len(), MAX_SCHEMAS);
    assert!(total_indexed < total_linear);
    let bytes = registry.by_source.capacity() * size_of::<Arc<TypedProjectionSchema>>();
    let digest = registry.digest();
    assert!(
        registry
            .register_schema(ranged(9000, "other", 1, 1))
            .is_err()
    );
    assert_eq!(registry.digest(), digest);
    eprintln!(
        "F5 schemas={MAX_SCHEMAS} probes={lookups} linear={total_linear} indexed={total_indexed} peak={peak_indexed} capacity_bytes={bytes}"
    );
}

#[test]
fn mixed_types_preserve_closed_interval_overlap_and_digest_order() {
    let schemas = [
        ranged(8, "source.z", 1, 2),
        ranged(5, "source.a", 1, 2),
        ranged(2, "source.a", 5, 8),
        ranged(1, "source.a", 9, 10),
        ranged(4, "source.b", u32::MAX, u32::MAX),
        ranged(3, "source.a", u32::MAX - 1, u32::MAX),
        ranged(7, "来源", 1, u32::MAX),
    ];
    let mut first = registry();
    let mut second = registry();
    for (forward, reverse) in schemas.iter().zip(schemas.iter().rev()) {
        first.register_schema(forward.clone()).unwrap();
        second.register_schema(reverse.clone()).unwrap();
        for name in [
            "",
            "source.a",
            "source.aa",
            "source.b",
            "source.z",
            "未注册",
            "来源",
        ] {
            for version in (0..12).chain([u32::MAX - 2, u32::MAX - 1, u32::MAX]) {
                compare_lookup(&first, name, version);
                compare_lookup(&second, name, version);
            }
        }
    }
    assert_eq!(first.digest(), second.digest());
    let digest = first.digest();
    for (low, high) in [
        (1, 1),
        (2, 5),
        (3, 9),
        (6, 7),
        (1, u32::MAX),
        (u32::MAX, u32::MAX),
    ] {
        assert_eq!(
            first
                .register_schema(ranged(6, "source.a", low, high))
                .unwrap_err()
                .code,
            "INVALID_TYPED_PROJECTION"
        );
        assert_eq!(first.digest(), digest);
        assert_eq!(first.by_source.len(), schemas.len());
        assert!(first.schema(6, 1).is_none());
    }
    let mut child = first.clone();
    child.register_schema(ranged(6, "source.a", 3, 4)).unwrap();
    assert!(first.schema_for("source.a", 4).is_none());
    assert_eq!(child.schema_for("source.a", 4).unwrap().schema_id, 6);
    assert_ne!(first.digest(), child.digest());
    assert_eq!(first.digest(), digest);
}

#[test]
fn stale_schema_cannot_claim_the_original_registration_or_source() {
    let original = schema((2, 4));
    let mut registry = registry();
    let initial = registry.digest();
    for change in 0..9 {
        let mut stale = original.clone();
        match change {
            0 => stale.type_url = "different".into(),
            1 => stale.source_schema_min = 1,
            2 => stale.source_schema_max = 5,
            3 => stale.generation += 1,
            4 => stale.fields[0].max_value_bytes += 1,
            5 => stale.fields[0].name = "renamed".into(),
            6 => stale.fields.clear(),
            7 => stale.version += 1,
            _ => stale.schema_id += 1,
        }
        assert_eq!(stale.digest(), original.digest());
        assert_eq!(
            registry.register_schema(stale).unwrap_err().code,
            "INVALID_TYPED_PROJECTION"
        );
        assert_eq!(registry.digest(), initial);
        assert!(registry.by_source.is_empty());
        assert!(registry.schemas.is_empty());
    }
    let digest = original.digest();
    registry.register_schema(original).unwrap();
    assert_eq!(
        registry.schema_for("type.test", 2).unwrap().digest(),
        digest
    );
    assert!(registry.schema_for("different", 2).is_none());
    assert!(registry.schema_for("type.test", 1).is_none());
}

#[test]
fn disabled_runtime_drops_only_projection_capabilities_and_keeps_original_usable() {
    let mut runtime = ColumnCodecRegistry::with_builtins();
    let projections = runtime.typed_projections_mut();
    projections.register_projector(Arc::new(Projector)).unwrap();
    for id in [1, 2] {
        projections.register_schema(schema((id, id))).unwrap();
        assert_eq!(
            compare_lookup(projections, "type.test", id),
            (id as usize, id as usize)
        );
    }
    let source = TypedProjectionSource {
        type_url: "type.test",
        schema_version: 2,
        payload: b"value",
    };
    let before = projections.project(source).unwrap().unwrap();
    let disabled = runtime.without_typed_projections();
    assert!(disabled.typed_projections().is_empty());
    assert_eq!(disabled.typed_projections().by_source.capacity(), 0);
    assert!(
        disabled
            .typed_projections()
            .project(source)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        disabled.typed_predicates().digest(),
        runtime.typed_predicates().digest()
    );
    assert_eq!(
        runtime
            .typed_projections()
            .project(source)
            .unwrap()
            .unwrap(),
        before
    );
}
