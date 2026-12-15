use std::sync::atomic::AtomicUsize;

use super::*;
use crate::{TypedPredicateAlgorithm, TypedPredicateBound};

#[test]
fn page_counts_match_prefix_sums_across_versions_empty_and_partial_groups() {
    let codecs = codecs();
    let scan = request(&codecs, 1);
    let filter = scan.selection.source_filter();
    for count in [0, 769] {
        let limits = ColumnarLimits {
            row_group_rows: 3,
            ..ColumnarLimits::default()
        };
        let rows: Vec<_> = (0..count)
            .map(|i| {
                row(
                    &format!("id-{:04}", i / 2),
                    i as u64 + 1,
                    "candidate.typed",
                    12,
                )
            })
            .collect();
        for bytes in [
            crate::codec::encode_v2_fixture(rows.clone(), &limits).unwrap(),
            crate::codec::encode_sorted(rows.clone(), &limits).unwrap(),
        ] {
            let reader =
                SegmentReader::open_with_codec_registry(bytes, limits.clone(), codecs.clone())
                    .unwrap();
            let mut prefix_visits = 0;
            let mut positions = 0;
            for after in std::iter::once(None)
                .chain((0..count).step_by(2).map(|i| Some(&rows[i].resource_id)))
            {
                let prefix = reader.groups.iter().take_while(|g| {
                    after.is_some_and(|id| !g.max_id().cmp_str(id.as_str()).is_gt())
                });
                let mut groups = 0;
                let mut skipped = 0;
                for group in prefix {
                    groups += 1;
                    skipped += group.row_count as u64;
                }
                prefix_visits += groups;
                positions += 1;
                let expected = rows
                    .iter()
                    .find(|r| after.is_none_or(|id| &r.resource_id > id));
                let mut stop = |id: &ResourceId, _: PhysicalCandidateKind| {
                    assert_eq!(id, &expected.unwrap().resource_id);
                    Ok(CandidateVisitControl::Stop)
                };
                let page = reader
                    .visit_typed_physical_candidates_after(&scan, after, &mut stop)
                    .unwrap();
                let ids = reader
                    .visit_schema_physical_resource_ids_after(filter, 1, after, None, &mut stop)
                    .unwrap();
                assert_eq!(
                    (page.cursor_skipped_groups, page.cursor_skipped_rows),
                    (groups, skipped)
                );
                assert_eq!(
                    (ids.cursor_skipped_groups, ids.cursor_skipped_rows),
                    (groups, skipped)
                );
                assert_eq!(page.exhausted, expected.is_none());
                assert_eq!(ids.exhausted, expected.is_none());
            }
            if count != 0 {
                assert_eq!(reader.groups.len(), 257);
                eprintln!(
                    "F4 cursor groups=257 positions={positions} old_prefix_visits={prefix_visits} new_prefix_visits=0"
                );
            }
        }
    }
}

const BOUND_BYTES: usize = 128 * 1024;

fn bounds(predicate: &TypedPredicate) -> [usize; 2] {
    [predicate.lower(), predicate.upper()].map(|bound| {
        let TypedColumnValue::Utf8String(text) = &bound.unwrap().value else {
            unreachable!()
        };
        assert_eq!(text.len(), BOUND_BYTES);
        text.as_ptr() as usize
    })
}

#[derive(Debug)]
struct RangeProbe {
    original: [usize; 2],
    evaluations: AtomicUsize,
}

impl TypedPredicateAlgorithm for RangeProbe {
    fn key(&self) -> TypedPredicateAlgorithmKey {
        TypedPredicateAlgorithmKey::new(1501, 1)
    }

    fn name(&self) -> &'static str {
        "bound_address_probe"
    }

    fn supports(&self, kind: TypedValueKind, op: TypedPredicateOperator) -> bool {
        kind == TypedValueKind::Utf8String && op == TypedPredicateOperator::Between
    }

    fn evaluate(
        &self,
        predicate: &TypedPredicate,
        value: Option<&TypedColumnValue>,
    ) -> Result<bool> {
        assert_eq!(bounds(predicate), self.original);
        self.evaluations.fetch_add(1, Ordering::Relaxed);
        Ok(value.is_some_and(|v| {
            v >= &predicate.lower().unwrap().value && v <= &predicate.upper().unwrap().value
        }))
    }
}

#[derive(Debug)]
struct TextProjector;

impl TypedColumnProjector for TextProjector {
    fn key(&self) -> TypedProjectorKey {
        TypedProjectorKey::new(1502, 1)
    }

    fn project(
        &self,
        _: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> Result<()> {
        output.push(Some(TypedColumnValue::Utf8String("middle".into())));
        Ok(())
    }
}

#[test]
fn plugin_observes_the_original_long_string_bounds_in_every_group() {
    let bound = |s: &str| {
        TypedPredicateBound::new(TypedColumnValue::Utf8String(s.repeat(BOUND_BYTES)), true)
    };
    let predicate = TypedPredicate::between(
        TypedPredicateAlgorithmKey::new(1501, 1),
        bound("a"),
        bound("z"),
    )
    .unwrap();
    let probe = Arc::new(RangeProbe {
        original: bounds(&predicate),
        evaluations: AtomicUsize::new(0),
    });
    let mut registry = ColumnCodecRegistry::with_builtins();
    registry
        .typed_predicates_mut()
        .register(probe.clone())
        .unwrap();
    let schema = TypedProjectionSchema::new(
        1503,
        1,
        1,
        TextProjector.key(),
        "page.text",
        1,
        1,
        vec![TypedField {
            field_id: 1,
            name: "label".into(),
            kind: TypedValueKind::Utf8String,
            nullable: false,
            max_value_bytes: BOUND_BYTES,
        }],
    )
    .unwrap();
    let scan = TypedPredicateScanRequest::new(
        TypedColumnSelection::from_schema(&schema, 1).unwrap(),
        predicate,
        64,
    )
    .unwrap();
    registry
        .typed_projections_mut()
        .register_projector(Arc::new(TextProjector))
        .unwrap();
    registry
        .typed_projections_mut()
        .register_schema(schema)
        .unwrap();
    let registry = Arc::new(registry);
    let limits = ColumnarLimits {
        row_group_rows: 2,
        ..ColumnarLimits::default()
    };
    let mut encoder =
        SortedSegmentEncoder::new_with_codecs(limits.clone(), registry.clone()).unwrap();
    for i in 0..64 {
        encoder
            .push(row(&format!("id-{i:02}"), 1, "page.text", 1))
            .unwrap();
    }
    let (bytes, _) = encoder.finish().unwrap();
    let reader = SegmentReader::open_with_codec_registry(bytes, limits, registry).unwrap();
    let mut copied = 0;
    for group in reader.groups.iter() {
        let prior = TypedPredicateScanRequest::new(
            scan.selection.clone(),
            scan.predicate.clone(),
            group.row_count,
        )
        .unwrap();
        for (address, original) in bounds(&prior.predicate).into_iter().zip(probe.original) {
            assert_ne!(address, original);
            copied += BOUND_BYTES;
        }
    }
    let page = reader
        .visit_typed_physical_candidates_after(&scan, None, &mut |_, _| {
            Ok(CandidateVisitControl::Continue)
        })
        .unwrap();
    assert!(page.exhausted);
    assert_eq!(page.candidate.physical_candidates, 64);
    assert_eq!(page.candidate.predicate.statistics_read_calls, 32);
    assert_eq!(page.candidate.predicate.value.pack_read_calls, 32);
    assert_eq!(probe.evaluations.load(Ordering::Relaxed), 64);
    assert_eq!(copied, 8 * 1024 * 1024);
    assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
    eprintln!(
        "F4 bounds groups=32 evaluations=64 bytes_per_bound={BOUND_BYTES} prior_copied_bytes={copied} borrowed_copied_bytes=0"
    );
}

#[test]
fn page_limit_applies_after_cursor_and_preserves_lookahead_and_error_order() {
    let registry = codecs();
    let limits = ColumnarLimits {
        row_group_rows: 4,
        ..ColumnarLimits::default()
    };
    let mut encoder =
        SortedSegmentEncoder::new_with_codecs(limits.clone(), registry.clone()).unwrap();
    for id in ["a", "b", "c", "d"] {
        encoder.push(row(id, 1, "candidate.typed", 12)).unwrap();
    }
    let (bytes, _) = encoder.finish().unwrap();
    let reader = SegmentReader::open_with_codec_registry(bytes, limits, registry.clone()).unwrap();
    let mut scan = request(&registry, 1);
    let after = ResourceId::parse("b").unwrap();
    let mut visited = Vec::new();
    let page = reader
        .visit_typed_physical_candidates_after(&scan, Some(&after), &mut |id, _| {
            visited.push(id.as_str().to_owned());
            Ok(if id.as_str() == "d" {
                CandidateVisitControl::Stop
            } else {
                CandidateVisitControl::Continue
            })
        })
        .unwrap();
    assert_eq!(visited, ["c", "d"]);
    assert!(!page.exhausted);
    assert_eq!(page.candidate.physical_candidates, 1);
    assert_eq!(page.lookahead_candidates, 1);
    assert_eq!(page.candidate.predicate.rows_matched, 4);
    assert_eq!(
        page.candidate.predicate.maximum_candidate_admitted_bytes,
        16
    );
    assert!(reader.scan_typed_physical_candidates(&scan).is_err());
    assert!(
        reader
            .visit_typed_physical_candidates_after(&scan, Some(&after), &mut |_, _| Ok(
                CandidateVisitControl::Continue
            ))
            .is_err()
    );
    scan.selection.kind = TypedValueKind::Boolean;
    let failure = |req: &TypedPredicateScanRequest| {
        reader
            .visit_typed_physical_candidates_after(req, None, &mut |_, _| unreachable!())
            .unwrap_err()
            .code
    };
    assert_eq!(failure(&scan), "INVALID_TYPED_PREDICATE_SCAN");
    scan.deadline = Some(Deadline::after(Duration::ZERO));
    assert_eq!(failure(&scan), "DEADLINE_EXCEEDED");
    assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
}

#[test]
fn registry_rejects_forged_source_type_and_each_version_boundary() {
    let (reader, registry) = reader();
    let schema = registry.typed_projections().schema(802, 1).unwrap();
    for (name, low, high) in [
        ("other", 1, 1),
        ("candidate.typed", 1, 2),
        ("candidate.typed", 0, 1),
        ("candidate.typed", 2, 2),
    ] {
        let mut forged = schema.as_ref().clone();
        forged.type_url = name.into();
        forged.source_schema_min = low;
        forged.source_schema_max = high;
        let mut scan = request(&registry, 6);
        scan.selection = TypedColumnSelection::from_schema(&forged, 1).unwrap();
        assert_eq!(scan.selection.schema_digest, schema.digest());
        let error = reader
            .visit_typed_physical_candidates_after(&scan, None, &mut |_, _| unreachable!())
            .unwrap_err();
        assert_eq!(error.code, "INVALID_TYPED_PROJECTION");
    }
    assert_eq!(reader.lazy_usage().metadata_read_calls, 0);
}
