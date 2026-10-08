use super::*;

fn mixed() -> RetentionCatalog {
    let catalog = RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    catalog.mark_failed(Generation(1), "BUILD_IO").unwrap();
    catalog.publish_ready(ready(2, 10, 12)).unwrap();
    catalog.mark_failed(Generation(2), "OPEN_IO").unwrap();
    catalog
}

#[test]
fn mixed_discard_keeps_origin_and_history_with_one_atomic_revision() {
    let catalog = mixed();
    let originals = catalog.records().unwrap();
    let before = catalog.summary().unwrap();
    let prepared = catalog
        .prepare_failed_discard(&[Generation(1), Generation(2)], CommitSeq(13))
        .unwrap();
    assert_eq!(catalog.records().unwrap(), originals);
    assert_eq!(catalog.summary().unwrap(), before);
    let receipt = catalog
        .discard_failed(&[Generation(1), Generation(2)], CommitSeq(13))
        .unwrap();
    assert_eq!(receipt.generations, vec![Generation(1), Generation(2)]);
    assert_eq!(receipt.commit_seq, CommitSeq(13));
    assert_eq!(receipt, prepared);
    let after = catalog.summary().unwrap();
    assert_eq!(after.revision, before.revision + 1);
    assert_eq!(after.total, before.total);
    assert_eq!(after.provider_config_bytes, before.provider_config_bytes);
    assert_eq!(after.counts.failed, 0);
    assert_eq!(after.counts.reclaimed, 2);
    assert_eq!(after.referenced_artifact_bytes, 0);
    for mut expected in originals {
        expected.state = RetentionLifecycleState::Reclaimed;
        expected.reclaimed_at = Some(CommitSeq(13));
        validate_record(&expected).unwrap();
        assert_eq!(
            catalog.get(expected.descriptor.generation).unwrap(),
            Some(expected)
        );
    }
    let mut visits = 0;
    catalog
        .visit_bound_artifacts(|_, _| {
            visits += 1;
            Ok::<(), ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(visits, 0);
    assert_eq!(catalog.next_generation().unwrap(), Generation(3));
    assert!(
        catalog
            .discard_failed(&receipt.generations, CommitSeq(14))
            .is_err()
    );
    assert_eq!(catalog.summary().unwrap(), after);
}

#[test]
fn malformed_batches_and_later_invalid_member_do_not_change_any_record_or_summary() {
    let catalog = mixed();
    let before = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    for (generations, commit) in [
        (vec![], 13),
        (vec![Generation(0)], 13),
        (vec![Generation(1)], 0),
        (vec![Generation(1), Generation(1)], 13),
        (vec![Generation(2), Generation(1)], 13),
        (vec![Generation(1), Generation(3)], 13),
        (vec![Generation(1), Generation(2)], 12),
        (vec![Generation(1)], 10),
        ((1..=257).map(Generation).collect(), 13),
    ] {
        assert!(
            catalog
                .discard_failed(&generations, CommitSeq(commit))
                .is_err()
        );
        assert_eq!(catalog.records().unwrap(), before);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
    assert!(catalog.reclaim(&[Generation(1)], CommitSeq(13)).is_err());
    assert_eq!(catalog.records().unwrap(), before);
}

#[test]
fn every_non_failed_lifecycle_and_active_identity_is_rejected() {
    let catalog = mixed();
    catalog.register(building(3, 10)).unwrap();
    catalog.publish_ready(ready(4, 10, 10)).unwrap();
    catalog
        .activate(Generation(4), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    catalog.publish_ready(ready(5, 10, 10)).unwrap();
    catalog
        .activate(
            Generation(5),
            Some(Generation(4)),
            CommitSeq(12),
            CommitSeq(12),
        )
        .unwrap();
    catalog.publish_ready(ready(6, 10, 10)).unwrap();
    catalog
        .discard_failed(&[Generation(2)], CommitSeq(13))
        .unwrap();
    let before = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    for invalid in [2, 3, 4, 5, 6] {
        let mut batch = vec![Generation(1), Generation(invalid)];
        batch.sort();
        assert!(catalog.discard_failed(&batch, CommitSeq(14)).is_err());
        assert_eq!(catalog.records().unwrap(), before);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
    // Even corrupted active bookkeeping cannot release a Failed active identity.
    catalog.state.write().unwrap().active = Some(Generation(1));
    assert!(
        catalog
            .discard_failed(&[Generation(1)], CommitSeq(14))
            .is_err()
    );
    assert_eq!(catalog.records().unwrap(), before);
}

#[test]
fn one_and_maximum_batches_are_supported_but_statistics_overflow_is_atomic() {
    for count in [1, MAX_RETENTION_FAILED_DISCARD_GENERATIONS] {
        let catalog = RetentionCatalog::default();
        let generations: Vec<_> = (1..=count as u64).map(Generation).collect();
        for generation in &generations {
            catalog.register(building(generation.0, 10)).unwrap();
            catalog.mark_failed(*generation, "BUILD_IO").unwrap();
        }
        catalog.discard_failed(&generations, CommitSeq(11)).unwrap();
        assert_eq!(catalog.summary().unwrap().counts.reclaimed, count as u64);
    }
    for case in 0..4 {
        let catalog = mixed();
        {
            let mut state = catalog.state.write().unwrap();
            match case {
                0 => state.summary.revision = u64::MAX,
                1 => state.summary.counts.failed = 1,
                2 => state.summary.counts.reclaimed = u64::MAX - 1,
                _ => state.summary.referenced_artifact_bytes = 0,
            }
        }
        let before = catalog.records().unwrap();
        let summary = catalog.summary().unwrap();
        assert!(
            catalog
                .discard_failed(&[Generation(1), Generation(2)], CommitSeq(13))
                .is_err()
        );
        assert_eq!(catalog.records().unwrap(), before);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
}

#[test]
fn reclaimed_shapes_require_real_failed_or_retired_origin() {
    let catalog = mixed();
    catalog
        .discard_failed(&[Generation(1), Generation(2)], CommitSeq(13))
        .unwrap();
    let records = catalog.records().unwrap();
    for record in &records {
        for mutation in [
            |r: &mut RetentionGenerationRecord| r.reclaimed_at = None,
            |r: &mut RetentionGenerationRecord| r.reclaimed_at = Some(CommitSeq(10)),
            |r: &mut RetentionGenerationRecord| r.failure_code = None,
            |r: &mut RetentionGenerationRecord| r.failure_code = Some("bad code".into()),
            |r: &mut RetentionGenerationRecord| r.activated_at = Some(CommitSeq(11)),
            |r: &mut RetentionGenerationRecord| r.retired_at = Some(CommitSeq(12)),
        ] {
            let mut invalid = record.clone();
            mutation(&mut invalid);
            assert!(validate_record(&invalid).is_err());
        }
        assert!(catalog.register(record.clone()).is_err());
        assert!(catalog.publish_ready(record.clone()).is_err());
    }
    let mut invalid = records[0].clone();
    invalid.watermark.delta_seq = CommitSeq(1);
    assert!(validate_record(&invalid).is_err());
    let mut invalid = records[1].clone();
    invalid.artifact.as_mut().unwrap().authority.head = 9;
    assert!(validate_record(&invalid).is_err());
    // Existing Retired reclamation is still a valid, distinct terminal form.
    let retired = RetentionCatalog::default();
    retired.publish_ready(ready(1, 10, 10)).unwrap();
    retired
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    retired.publish_ready(ready(2, 10, 10)).unwrap();
    retired
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(12),
            CommitSeq(12),
        )
        .unwrap();
    retired.reclaim(&[Generation(1)], CommitSeq(13)).unwrap();
    validate_record(&retired.get(Generation(1)).unwrap().unwrap()).unwrap();
}

#[test]
fn failed_discard_wire_is_canonical_and_unknown_fields_are_not_accepted() {
    let discard = RetentionFailedDiscard {
        generations: vec![Generation(1), Generation(2)],
        commit_seq: CommitSeq(13),
    };
    let wire = serde_json::to_string(&discard).unwrap();
    assert_eq!(wire, r#"{"generations":[1,2],"commit_seq":13}"#);
    assert_eq!(
        serde_json::from_str::<RetentionFailedDiscard>(&wire).unwrap(),
        discard
    );
    assert!(
        serde_json::from_str::<RetentionFailedDiscard>(
            r#"{"generations":[1],"commit_seq":13,"path":"x"}"#
        )
        .is_err()
    );
}
