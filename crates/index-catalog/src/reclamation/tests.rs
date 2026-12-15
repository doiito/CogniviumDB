use super::*;
use crate::frontier_tests::ready;

fn retired_catalog() -> (IndexCatalog, IndexId) {
    let catalog = IndexCatalog::default();
    let id = IndexId::parse("selected-test").unwrap();
    for generation in 1..=3 {
        let mut record = ready(
            id.as_str(),
            generation,
            10 + generation,
            ConsistencyCapability::Synchronous,
        );
        record.provider_config = vec![b'x'; 64 * 1024];
        record.descriptor.config_digest = Digest::blake3(&record.provider_config);
        record.artifact = Some(GenerationArtifact {
            manifest_digest: Digest::blake3(&generation.to_be_bytes()),
            encryption: None,
            watermark: record.watermark,
            total_bytes: 1,
            verification: IndexVerificationReport {
                checked_files: 1,
                ..Default::default()
            },
        });
        catalog.publish_ready(record).unwrap();
        catalog
            .activate(
                &id,
                Generation(generation),
                (generation > 1).then_some(Generation(generation - 1)),
                CommitSeq(10 + generation),
            )
            .unwrap();
    }
    (catalog, id)
}

#[test]
fn canonical_preflight_matches_apply_and_is_read_only() {
    let (catalog, id) = retired_catalog();
    let before = serde_json::to_vec(&catalog.all_records().unwrap()).unwrap();
    for (generations, commit) in [
        (vec![Generation(2), Generation(1)], 14),
        (vec![Generation(1), Generation(1)], 14),
        (vec![Generation(0)], 14),
        (vec![Generation(1), Generation(3)], 14),
        (vec![Generation(1), Generation(4)], 14),
        (vec![Generation(1), Generation(2)], 13),
        (vec![], 0),
        ((1..=257).map(Generation).collect(), 14),
    ] {
        assert!(
            catalog
                .validate_reclamation(&Reclamation {
                    index_id: id.clone(),
                    generations,
                    commit_seq: CommitSeq(commit)
                })
                .is_err()
        );
        assert_eq!(
            serde_json::to_vec(&catalog.all_records().unwrap()).unwrap(),
            before
        );
    }
    let request = Reclamation {
        index_id: id.clone(),
        generations: vec![Generation(1), Generation(2)],
        commit_seq: CommitSeq(14),
    };
    catalog.validate_reclamation(&request).unwrap();
    assert_eq!(
        serde_json::to_vec(&catalog.all_records().unwrap()).unwrap(),
        before
    );
    assert_eq!(
        catalog
            .reclaim(&id, &request.generations, request.commit_seq)
            .unwrap(),
        request
    );
    assert!(catalog.validate_reclamation(&request).is_err());
    catalog.verify(None).unwrap();
    catalog
        .validate_reclamation(&Reclamation {
            index_id: id,
            generations: vec![],
            commit_seq: CommitSeq(15),
        })
        .unwrap();
}

#[test]
fn selected_inventory_borrows_only_requested_digests_and_stops_on_error() {
    let (catalog, id) = retired_catalog();
    let original = {
        let state = catalog.read().unwrap();
        std::ptr::from_ref(
            &state.entries[&(id.clone(), Generation(2))]
                .artifact
                .as_ref()
                .unwrap()
                .manifest_digest,
        )
    };
    let mut visited = 0;
    catalog
        .visit_selected_bindings(&id, &[Generation(2)], |generation, digest| {
            assert_eq!(generation, Generation(2));
            assert!(std::ptr::eq(digest.unwrap(), original));
            visited += 1;
            Ok::<_, ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(visited, 1);
    catalog
        .visit_selected_bindings::<()>(&id, &[], |_, _| panic!("empty selection"))
        .unwrap()
        .unwrap();
    assert!(
        catalog
            .visit_selected_bindings::<()>(&id, &[Generation(1), Generation(4)], |_, _| panic!(
                "missing member before visitor"
            ))
            .is_err()
    );
    let mut visited = Vec::new();
    let error = catalog
        .visit_selected_bindings(&id, &[Generation(1), Generation(2)], |generation, _| {
            visited.push(generation);
            Err("stop")
        })
        .unwrap();
    assert_eq!(error, Err("stop"));
    assert_eq!(visited, [Generation(1)]);
}

#[test]
fn corrupted_live_membership_is_rejected_by_preflight_and_apply() {
    let (catalog, id) = retired_catalog();
    catalog.state.write().unwrap().live = LiveGenerations::default();
    let request = Reclamation {
        index_id: id.clone(),
        generations: vec![Generation(1)],
        commit_seq: CommitSeq(14),
    };
    assert_eq!(
        catalog.validate_reclamation(&request).unwrap_err().code,
        "CATALOG_FRONTIER_CORRUPT"
    );
    assert_eq!(
        catalog
            .reclaim(&id, &request.generations, request.commit_seq)
            .unwrap_err()
            .code,
        "CATALOG_FRONTIER_CORRUPT"
    );
}
