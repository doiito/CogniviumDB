use cognivium_index_api::IndexIntegrityDepth;
use cognivium_index_catalog::{GenerationRecord, LifecycleState};
use cogniviumdb::Database;
use cogniviumdb::engine::IndexScrubVerification;

use super::rotation_expectations::{default_generation_after, default_head_after};

#[derive(Clone, Copy)]
struct Slot {
    id: &'static str,
    provider: &'static str,
    persistent: bool,
}

// Independent acceptance authority: do not derive this set from the catalog or rotation registry.
const SLOTS: [Slot; 8] = [
    Slot {
        id: "claim-fulltext",
        provider: "builtin.bm25.paged",
        persistent: true,
    },
    Slot {
        id: "claim-vector",
        provider: "builtin.vector.paged-exact",
        persistent: true,
    },
    Slot {
        id: "claim-graph",
        provider: "builtin.graph.csr-csc",
        persistent: true,
    },
    Slot {
        id: "claim-graph-analytics",
        provider: "builtin.graph.analytics.paged",
        persistent: true,
    },
    Slot {
        id: "resource-current",
        provider: "builtin.scalar",
        persistent: false,
    },
    Slot {
        id: "memory-fulltext",
        provider: "builtin.bm25.paged",
        persistent: true,
    },
    Slot {
        id: "memory-temporal",
        provider: "builtin.scalar",
        persistent: false,
    },
    Slot {
        id: "claim-sparse",
        provider: "builtin.sparse.paged",
        persistent: true,
    },
];

fn active_record(
    records: &[GenerationRecord],
    slot: Slot,
    expected_generation: u64,
) -> Result<&GenerationRecord, &'static str> {
    if records
        .iter()
        .any(|record| record.descriptor.id.as_str() != slot.id)
    {
        return Err("unexpected catalog index identity");
    }
    let mut active = records
        .iter()
        .filter(|record| record.state == LifecycleState::Active);
    let record = active.next().ok_or("missing active generation")?;
    if active.next().is_some() {
        return Err("duplicate active generation");
    }
    if record.descriptor.generation.0 != expected_generation
        || record.descriptor.provider.as_str() != slot.provider
        || record.artifact.is_some() != slot.persistent
    {
        return Err("active generation differs from the fixed slot contract");
    }
    Ok(record)
}

fn scrub_record(
    scrubs: &[IndexScrubVerification],
    slot: Slot,
    expected_generation: u64,
) -> Result<&IndexScrubVerification, &'static str> {
    let mut matches = scrubs
        .iter()
        .filter(|scrub| scrub.index_id.as_str() == slot.id);
    let scrub = matches.next().ok_or("missing slot scrub")?;
    if matches.next().is_some() {
        return Err("duplicate slot scrub");
    }
    if scrub.generation.0 != expected_generation || scrub.provider.as_str() != slot.provider {
        return Err("scrub generation or provider differs from the fixed slot contract");
    }
    let integrity = &scrub.integrity;
    if slot.persistent {
        if integrity.depth != IndexIntegrityDepth::FullArtifact
            || integrity.checked_files == 0
            || integrity.checked_bytes == 0
        {
            return Err("persistent slot lacks full artifact evidence");
        }
    } else if integrity.depth != IndexIntegrityDepth::Structural
        || integrity.checked_files != 0
        || integrity.checked_pages != 0
        || integrity.checked_bytes != 0
    {
        return Err("resident slot reports unexpected physical artifact evidence");
    }
    Ok(scrub)
}

pub(super) fn assert_all_eight(database: &Database, windows: u64) {
    assert!(matches!(windows, 32 | 33 | 64 | 65));
    let head = default_head_after(windows);
    let sparse_base = if windows <= 33 { 746 } else { 1495 };
    let analytics_base = if windows <= 33 { 749 } else { 1498 };
    assert_eq!(database.metrics().unwrap().commit_seq, head);
    // One full verification receipt shared by all eight checks; no per-slot full rehash.
    let report = database.verify().unwrap();
    assert!(report.valid);
    assert_eq!(report.commit_seq, head);
    for slot in SLOTS {
        let generation = default_generation_after(slot.id, windows);
        let records = database.index_generations("system", slot.id).unwrap();
        let active = active_record(&records, slot, generation)
            .unwrap_or_else(|error| panic!("{}: {error}", slot.id));
        let scrub = scrub_record(&report.index_scrubs, slot, generation)
            .unwrap_or_else(|error| panic!("{}: {error}", slot.id));
        if slot.id == "claim-graph-analytics" {
            assert_eq!(active.watermark.base_seq.0, analytics_base);
        }
        if slot.id == "claim-sparse" {
            assert_eq!(active.watermark.base_seq.0, sparse_base);
            assert_eq!(active.watermark.delta_seq.0, head);
            assert_eq!(scrub.integrity.checked_files, 4);
            assert!(scrub.integrity.checked_pages > 0);
        }
    }
    assert_eq!(database.metrics().unwrap().commit_seq, head);
}

#[test]
fn fixed_inventory_is_eight_distinct_slots() {
    let ids = SLOTS
        .iter()
        .map(|slot| slot.id)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids.len(), 8);
    assert_eq!(SLOTS.iter().filter(|slot| slot.persistent).count(), 6);
}

#[test]
fn real_catalog_and_scrub_mutations_cannot_satisfy_inventory() {
    use cognivium_types::{Generation, IndexId, ProviderId};
    use cogniviumdb::DatabaseConfig;
    use cogniviumdb::model::{IndexActivationRequest, IndexBuildRequest};

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    // Exercise both artifact-owning and resident contracts using real published generations.
    for slot in [SLOTS[0], SLOTS[4]] {
        let built = database
            .build_index_generation(
                "system",
                &format!("build-{}", slot.id),
                &IndexBuildRequest {
                    index_id: slot.id.into(),
                    provider: slot.provider.into(),
                    config: serde_json::json!({}),
                },
            )
            .unwrap();
        assert_eq!(built.version, 2);
        database
            .activate_index_generation(
                "system",
                slot.id,
                &format!("activate-{}", slot.id),
                &IndexActivationRequest {
                    generation: built.version,
                    expected_active_generation: None,
                },
            )
            .unwrap();
    }
    let report = database.verify().unwrap();
    assert!(report.valid);
    let persistent_records = database.index_generations("system", SLOTS[0].id).unwrap();
    let artifact = active_record(&persistent_records, SLOTS[0], 2)
        .unwrap()
        .artifact
        .clone()
        .unwrap();
    for slot in [SLOTS[0], SLOTS[4]] {
        let records = database.index_generations("system", slot.id).unwrap();
        let active = active_record(&records, slot, 2).unwrap();
        assert!(active_record(&[], slot, 2).is_err());
        assert!(active_record(&[active.clone(), active.clone()], slot, 2).is_err());
        for fault in 0..5 {
            let mut wrong = active.clone();
            match fault {
                0 => wrong.descriptor.id = IndexId::parse("wrong-index").unwrap(),
                1 => wrong.descriptor.provider = ProviderId::parse("wrong.provider").unwrap(),
                2 => wrong.descriptor.generation = Generation(3),
                3 => wrong.state = LifecycleState::Retired,
                _ => {
                    wrong.artifact = if slot.persistent {
                        None
                    } else {
                        Some(artifact.clone())
                    }
                }
            }
            assert!(
                active_record(&[wrong], slot, 2).is_err(),
                "{} catalog fault {fault}",
                slot.id
            );
        }
        let scrub = scrub_record(&report.index_scrubs, slot, 2).unwrap();
        let copy = || IndexScrubVerification {
            index_id: scrub.index_id.clone(),
            generation: scrub.generation,
            provider: scrub.provider.clone(),
            integrity: scrub.integrity.clone(),
        };
        assert!(scrub_record(&[], slot, 2).is_err());
        assert!(scrub_record(&[copy(), copy()], slot, 2).is_err());
        for fault in 0..6 {
            let mut wrong = copy();
            match fault {
                0 => wrong.index_id = IndexId::parse("wrong-index").unwrap(),
                1 => wrong.provider = ProviderId::parse("wrong.provider").unwrap(),
                2 => wrong.generation = Generation(3),
                3 => {
                    wrong.integrity.depth = if slot.persistent {
                        IndexIntegrityDepth::Structural
                    } else {
                        IndexIntegrityDepth::FullArtifact
                    }
                }
                4 => wrong.integrity.checked_files = u32::from(!slot.persistent),
                _ => wrong.integrity.checked_bytes = u64::from(!slot.persistent),
            }
            assert!(
                scrub_record(&[wrong], slot, 2).is_err(),
                "{} scrub fault {fault}",
                slot.id
            );
        }
        if !slot.persistent {
            let mut wrong = copy();
            wrong.integrity.checked_pages = 1;
            assert!(scrub_record(&[wrong], slot, 2).is_err());
        }
    }
}
