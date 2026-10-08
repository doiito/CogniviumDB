use super::*;

fn retired(count: u64) -> RetentionCatalog {
    let catalog = RetentionCatalog::default();
    for generation in 1..=count + 1 {
        let target = 10 + generation * 2;
        catalog
            .publish_ready(ready(generation, target, target))
            .unwrap();
        catalog
            .activate(
                Generation(generation),
                (generation > 1).then(|| Generation(generation - 1)),
                CommitSeq(target + 1),
                CommitSeq(target + 1),
            )
            .unwrap();
    }
    catalog
}

#[test]
fn prepared_receipt_is_read_only_and_apply_preserves_history_in_one_revision() {
    for count in [1, MAX_RETENTION_RECLAMATION_GENERATIONS as u64] {
        let catalog = retired(count);
        let originals = catalog.records().unwrap();
        let before = catalog.summary().unwrap();
        let generations: Vec<_> = (1..=count).map(Generation).collect();
        let prepared = catalog
            .prepare_reclamation(&generations, CommitSeq(1000))
            .unwrap();
        catalog.validate_reclamation(&prepared).unwrap();
        assert_eq!(catalog.records().unwrap(), originals);
        assert_eq!(catalog.summary().unwrap(), before);
        assert_eq!(
            catalog.reclaim(&generations, CommitSeq(1000)).unwrap(),
            prepared
        );
        let after = catalog.summary().unwrap();
        assert_eq!(after.revision, before.revision + 1);
        assert_eq!(after.total, before.total);
        assert_eq!(after.provider_config_bytes, before.provider_config_bytes);
        assert_eq!(after.counts.reclaimed, count);
        assert_eq!(after.counts.retired, 0);
        assert_eq!(after.referenced_artifact_bytes, 4096);
        for mut expected in originals {
            if expected.descriptor.generation.0 <= count {
                expected.state = RetentionLifecycleState::Reclaimed;
                expected.reclaimed_at = Some(CommitSeq(1000));
            }
            validate_record(&expected).unwrap();
            assert_eq!(
                catalog.get(expected.descriptor.generation).unwrap(),
                Some(expected)
            );
        }
        assert!(catalog.validate_reclamation(&prepared).is_err());
        assert_eq!(catalog.summary().unwrap(), after);
    }
}

#[test]
fn malformed_or_later_ineligible_targets_fail_without_any_mutation() {
    let catalog = retired(2);
    catalog.register(building(4, 10)).unwrap();
    catalog.mark_failed(Generation(4), "BUILD_IO").unwrap();
    catalog.register(building(5, 10)).unwrap();
    catalog.publish_ready(ready(6, 10, 10)).unwrap();
    let records = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    for (generations, commit) in [
        (vec![], 30),
        (vec![Generation(0)], 30),
        (vec![Generation(1)], 0),
        (vec![Generation(1), Generation(1)], 30),
        (vec![Generation(2), Generation(1)], 30),
        (vec![Generation(1), Generation(3)], 30),
        (vec![Generation(1), Generation(4)], 30),
        (vec![Generation(1), Generation(5)], 30),
        (vec![Generation(1), Generation(6)], 30),
        (vec![Generation(1), Generation(7)], 30),
        (vec![Generation(1), Generation(2)], 17),
        ((1..=257).map(Generation).collect(), 1000),
    ] {
        assert!(
            catalog
                .prepare_reclamation(&generations, CommitSeq(commit))
                .is_err()
        );
        assert!(catalog.reclaim(&generations, CommitSeq(commit)).is_err());
        assert_eq!(catalog.records().unwrap(), records);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
    catalog.state.write().unwrap().active = Some(Generation(1));
    assert!(catalog.reclaim(&[Generation(1)], CommitSeq(30)).is_err());
    assert_eq!(catalog.records().unwrap(), records);
}

#[test]
fn corrupted_retired_structure_or_checked_summary_rejects_whole_batch() {
    for case in 0..12 {
        let catalog = retired(2);
        {
            let mut state = catalog.state.write().unwrap();
            let record = state.entries.get_mut(&Generation(2)).unwrap();
            match case {
                0 => record.artifact = None,
                1 => record.artifact.as_mut().unwrap().authority.head = 1,
                2 => record.activated_at = None,
                3 => record.activated_at = Some(CommitSeq(14)),
                4 => record.retired_at = Some(CommitSeq(15)),
                5 => record.reclaimed_at = Some(CommitSeq(20)),
                6 => record.failure_code = Some("BUILD_IO".into()),
                7 => record.provider_config.push(0),
                8 => state.summary.revision = u64::MAX,
                9 => state.summary.counts.retired = 1,
                10 => state.summary.counts.reclaimed = u64::MAX - 1,
                _ => state.summary.referenced_artifact_bytes = 4096,
            }
        }
        let records = catalog.records().unwrap();
        let summary = catalog.summary().unwrap();
        assert!(
            catalog
                .prepare_reclamation(&[Generation(1), Generation(2)], CommitSeq(30))
                .is_err(),
            "case {case}"
        );
        assert!(
            catalog
                .reclaim(&[Generation(1), Generation(2)], CommitSeq(30))
                .is_err(),
            "case {case}"
        );
        assert_eq!(catalog.records().unwrap(), records);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
}

#[test]
fn preparation_is_not_authority_when_rollback_changes_eligibility() {
    let catalog = retired(2);
    let prepared = catalog
        .prepare_reclamation(&[Generation(1), Generation(2)], CommitSeq(30))
        .unwrap();
    catalog
        .rollback(Generation(2), Generation(3), CommitSeq(20), CommitSeq(20))
        .unwrap();
    let records = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    assert!(catalog.validate_reclamation(&prepared).is_err());
    assert!(
        catalog
            .reclaim(&prepared.generations, prepared.commit_seq)
            .is_err()
    );
    assert_eq!(catalog.records().unwrap(), records);
    assert_eq!(catalog.summary().unwrap(), summary);
}

#[test]
fn wire_is_canonical_without_silent_sorting_or_unknown_options() {
    let request = RetentionReclamation {
        generations: vec![Generation(1), Generation(2)],
        commit_seq: CommitSeq(30),
    };
    let wire = serde_json::to_string(&request).unwrap();
    assert_eq!(wire, r#"{"generations":[1,2],"commit_seq":30}"#);
    assert_eq!(
        serde_json::from_str::<RetentionReclamation>(&wire).unwrap(),
        request
    );
    assert!(
        serde_json::from_str::<RetentionReclamation>(
            r#"{"generations":[1],"commit_seq":30,"force":true}"#
        )
        .is_err()
    );
    let reversed: RetentionReclamation =
        serde_json::from_str(r#"{"generations":[2,1],"commit_seq":30}"#).unwrap();
    assert!(reversed.validate().is_err());
}
