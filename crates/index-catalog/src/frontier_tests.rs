use super::*;

pub(super) fn ready(
    id: &str,
    generation: u64,
    sequence: u64,
    consistency: ConsistencyCapability,
) -> GenerationRecord {
    let mut record = super::tests::record(generation, sequence);
    record.descriptor.id = IndexId::parse(id).unwrap();
    record.descriptor.capabilities.consistency = consistency;
    record.state = LifecycleState::Ready;
    record.watermark.base_seq = CommitSeq(sequence);
    record.watermark.delta_seq = CommitSeq(sequence);
    record
}

fn snapshot(catalog: &IndexCatalog) -> Vec<u8> {
    serde_json::to_vec(&catalog.all_records().unwrap()).unwrap()
}

fn complete_snapshot(catalog: &IndexCatalog) -> Vec<u8> {
    let state = catalog.read().unwrap();
    serde_json::to_vec(&(
        state.entries.values().collect::<Vec<_>>(),
        &state.active,
        &state.ready,
        &state.retired,
        state.live.snapshot(),
    ))
    .unwrap()
}

fn assert_independent_membership_oracle(catalog: &IndexCatalog) {
    catalog.verify(None).unwrap();
    let state = catalog.read().unwrap();
    let expected: BTreeMap<_, _> = state
        .entries
        .iter()
        .filter(|(_, record)| {
            matches!(
                record.state,
                LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
            )
        })
        .map(|(key, record)| (key.clone(), record.descriptor.capabilities.consistency))
        .collect();
    let actual = state.live.snapshot();
    assert_eq!(actual.len(), expected.len());
    assert_eq!(
        actual
            .into_iter()
            .map(|(consistency, key)| (key, consistency))
            .collect::<BTreeMap<_, _>>(),
        expected
    );
    let active: BTreeMap<_, _> = state
        .entries
        .iter()
        .filter(|(_, record)| record.state == LifecycleState::Active)
        .map(|((id, generation), _)| (id.clone(), *generation))
        .collect();
    assert_eq!(active, state.active);
    let ready: BTreeSet<_> = state
        .entries
        .iter()
        .filter(|(_, record)| record.state == LifecycleState::Ready)
        .map(|(key, _)| key.clone())
        .collect();
    let retired: BTreeSet<_> = state
        .entries
        .iter()
        .filter(|(_, record)| record.state == LifecycleState::Retired)
        .map(|(key, _)| key.clone())
        .collect();
    assert_eq!(ready, state.ready);
    assert_eq!(retired, state.retired);
}

#[test]
fn replayable_advance_is_atomic_across_consistency_buckets() {
    let catalog = IndexCatalog::default();
    for (id, sequence, consistency) in [
        ("sync", 10, ConsistencyCapability::Synchronous),
        ("delta", 20, ConsistencyCapability::DeltaAware),
        ("eventual", 30, ConsistencyCapability::EventuallyConsistent),
    ] {
        catalog
            .publish_ready(ready(id, 1, sequence, consistency))
            .unwrap();
    }
    let before = snapshot(&catalog);
    assert_eq!(
        catalog.advance_replayable(CommitSeq(15)).unwrap_err().code,
        "WATERMARK_REGRESSION"
    );
    assert_eq!(snapshot(&catalog), before);
    catalog.advance_replayable(CommitSeq(21)).unwrap();
    for (id, expected) in [("sync", 21), ("delta", 21), ("eventual", 30)] {
        assert_eq!(
            catalog
                .get(&IndexId::parse(id).unwrap(), Generation(1))
                .unwrap()
                .unwrap()
                .watermark
                .delta_seq
                .0,
            expected
        );
    }
    let before = snapshot(&catalog);
    assert!(catalog.advance_all(CommitSeq(25)).is_err());
    assert_eq!(snapshot(&catalog), before);
    catalog
        .advance_consistency(CommitSeq(22), ConsistencyCapability::Synchronous)
        .unwrap();
    assert_eq!(
        catalog
            .get(&IndexId::parse("delta").unwrap(), Generation(1))
            .unwrap()
            .unwrap()
            .watermark
            .delta_seq
            .0,
        21
    );
    assert_independent_membership_oracle(&catalog);
}

#[test]
fn terminal_history_does_not_enter_the_live_set_and_ranges_are_tenant_independent() {
    let catalog = IndexCatalog::default();
    let id = IndexId::parse("middle-index").unwrap();
    let mut previous = None;
    for generation in 1..=4_096 {
        let seq = generation * 3;
        catalog
            .publish_ready(ready(
                id.as_str(),
                generation,
                seq,
                ConsistencyCapability::Synchronous,
            ))
            .unwrap();
        catalog
            .activate(&id, Generation(generation), previous, CommitSeq(seq))
            .unwrap();
        if let Some(previous) = previous {
            catalog
                .reclaim(&id, &[previous], CommitSeq(seq + 1))
                .unwrap();
        }
        previous = Some(Generation(generation));
    }
    for (id, generation) in [("first-index", 99), ("last-index", 9_999)] {
        let mut record = ready(id, generation, 0, ConsistencyCapability::DeltaAware);
        record.state = LifecycleState::Building;
        catalog.register(record).unwrap();
        catalog
            .mark_failed(
                &IndexId::parse(id).unwrap(),
                Generation(generation),
                "EXPECTED",
            )
            .unwrap();
    }
    assert_eq!(catalog.read().unwrap().live.snapshot().len(), 1);
    let old = catalog
        .get(&id, Generation(1))
        .unwrap()
        .unwrap()
        .watermark
        .delta_seq;
    catalog.advance_replayable(CommitSeq(20_000)).unwrap();
    assert_eq!(
        catalog
            .get(&id, Generation(1))
            .unwrap()
            .unwrap()
            .watermark
            .delta_seq,
        old
    );
    assert_eq!(
        catalog
            .get(&id, Generation(4_096))
            .unwrap()
            .unwrap()
            .watermark
            .delta_seq,
        CommitSeq(20_000)
    );
    let records = catalog.records(&id).unwrap();
    assert_eq!(records.len(), 4_096);
    assert_eq!(records.first().unwrap().descriptor.generation.0, 1);
    assert_eq!(records.last().unwrap().descriptor.generation.0, 4_096);
    assert!(catalog.register(super::tests::record(1, 0)).is_ok());
    let before = snapshot(&catalog);
    assert!(
        catalog
            .publish_ready(ready(
                id.as_str(),
                4_096,
                0,
                ConsistencyCapability::Synchronous
            ))
            .is_err()
    );
    assert_eq!(snapshot(&catalog), before);
    assert_independent_membership_oracle(&catalog);
}

#[test]
fn corrupt_live_membership_fails_before_any_watermark_changes() {
    let catalog = IndexCatalog::default();
    catalog
        .publish_ready(ready("a", 1, 1, ConsistencyCapability::Synchronous))
        .unwrap();
    {
        let mut state = catalog.write().unwrap();
        state
            .live
            .insert(
                (IndexId::parse("missing").unwrap(), Generation(1)),
                ConsistencyCapability::DeltaAware,
            )
            .unwrap();
    }
    let before = snapshot(&catalog);
    assert_eq!(
        catalog.advance_replayable(CommitSeq(2)).unwrap_err().code,
        "CATALOG_FRONTIER_CORRUPT"
    );
    assert_eq!(snapshot(&catalog), before);
}

#[test]
fn randomized_lifecycle_matches_authority_scan_after_every_operation() {
    for seed in 1..=12_u64 {
        let catalog = IndexCatalog::default();
        let mut random = seed;
        for step in 1..=256_u64 {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005_u64)
                .wrapping_add(1);
            let number = (random >> 32) as usize;
            let id = IndexId::parse(format!("index-{}", number % 3)).unwrap();
            let consistency = [
                ConsistencyCapability::Synchronous,
                ConsistencyCapability::DeltaAware,
                ConsistencyCapability::EventuallyConsistent,
            ][number % 3];
            let records = catalog.records(&id).unwrap();
            let before_records = catalog.all_records().unwrap();
            let mut ready_generation = None;
            let mut advance_all = false;
            let mut advance_replayable = false;
            match number % 8 {
                0 => {
                    let mut record = ready(id.as_str(), step, step, consistency);
                    record.state = LifecycleState::Building;
                    catalog.register(record).unwrap();
                }
                1 => catalog
                    .publish_ready(ready(id.as_str(), step, step, consistency))
                    .unwrap(),
                2 => {
                    if let Some(record) = records
                        .iter()
                        .find(|record| record.state == LifecycleState::Building)
                    {
                        let mut watermark = record.watermark;
                        watermark.delta_seq = CommitSeq(step);
                        catalog
                            .mark_ready(&id, record.descriptor.generation, watermark)
                            .unwrap();
                        ready_generation = Some(record.descriptor.generation);
                    }
                }
                3 => {
                    if let Some(record) = records.iter().find(|record| {
                        matches!(
                            record.state,
                            LifecycleState::Ready | LifecycleState::Building
                        )
                    }) {
                        catalog
                            .mark_failed(&id, record.descriptor.generation, "EXPECTED")
                            .unwrap();
                    }
                }
                4 => {
                    catalog
                        .publish_ready(ready(id.as_str(), step, step, consistency))
                        .unwrap();
                    let previous = catalog
                        .active(&id)
                        .unwrap()
                        .map(|record| record.descriptor.generation);
                    catalog
                        .activate(&id, Generation(step), previous, CommitSeq(step))
                        .unwrap();
                }
                5 => {
                    if let Some(record) = records
                        .iter()
                        .find(|record| record.state == LifecycleState::Retired)
                    {
                        catalog.advance_all(CommitSeq(step)).unwrap();
                        advance_all = true;
                        let previous = catalog.active(&id).unwrap().unwrap().descriptor.generation;
                        catalog
                            .rollback(&id, record.descriptor.generation, previous, CommitSeq(step))
                            .unwrap();
                    }
                }
                6 => {
                    let retired: Vec<_> = records
                        .iter()
                        .filter(|record| record.state == LifecycleState::Retired)
                        .take(3)
                        .map(|record| record.descriptor.generation)
                        .collect();
                    catalog.reclaim(&id, &retired, CommitSeq(step)).unwrap();
                }
                _ => {
                    catalog.advance_replayable(CommitSeq(step)).unwrap();
                    advance_replayable = true;
                }
            }
            for before in before_records {
                let mut expected = before.watermark;
                let was_live = matches!(
                    before.state,
                    LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
                );
                if (was_live
                    && (advance_all
                        || (advance_replayable
                            && before.descriptor.capabilities.consistency
                                != ConsistencyCapability::EventuallyConsistent)))
                    || (before.descriptor.id == id
                        && Some(before.descriptor.generation) == ready_generation)
                {
                    expected.delta_seq = CommitSeq(step);
                }
                assert_eq!(
                    catalog
                        .get(&before.descriptor.id, before.descriptor.generation)
                        .unwrap()
                        .unwrap()
                        .watermark,
                    expected
                );
            }
            assert_independent_membership_oracle(&catalog);
            let before = snapshot(&catalog);
            assert!(
                catalog
                    .activate(
                        &id,
                        Generation(step),
                        Some(Generation(u64::MAX)),
                        CommitSeq(step)
                    )
                    .is_err()
            );
            assert_eq!(snapshot(&catalog), before);
            assert_independent_membership_oracle(&catalog);
        }
    }
}

#[test]
fn full_audit_detects_missing_wrong_extra_members_and_derived_mappings() {
    for corruption in 0..10 {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("audit").unwrap();
        catalog
            .publish_ready(ready(id.as_str(), 1, 1, ConsistencyCapability::Synchronous))
            .unwrap();
        catalog
            .activate(&id, Generation(1), None, CommitSeq(1))
            .unwrap();
        {
            let mut state = catalog.write().unwrap();
            let key = (id.clone(), Generation(1));
            match corruption {
                0 => state.live.remove(&key, ConsistencyCapability::Synchronous),
                1 => {
                    state.live.remove(&key, ConsistencyCapability::Synchronous);
                    state
                        .live
                        .insert(key, ConsistencyCapability::DeltaAware)
                        .unwrap();
                }
                2 => state
                    .live
                    .insert(
                        (id.clone(), Generation(2)),
                        ConsistencyCapability::DeltaAware,
                    )
                    .unwrap(),
                3 => {
                    state.active.clear();
                }
                4 => {
                    state.active.insert(id.clone(), Generation(2));
                }
                5 => {
                    state.entries.get_mut(&key).unwrap().descriptor.generation = Generation(2);
                }
                6 => {
                    state.ready.insert(key);
                }
                7 => {
                    state.retired.insert(key);
                }
                8 => {
                    state.entries.get_mut(&key).unwrap().state = LifecycleState::Ready;
                }
                _ => {
                    state.entries.get_mut(&key).unwrap().state = LifecycleState::Retired;
                }
            }
        }
        let before = complete_snapshot(&catalog);
        assert!(catalog.verify(None).is_err(), "corruption {corruption}");
        assert_eq!(complete_snapshot(&catalog), before);
    }
    let catalog = IndexCatalog::default();
    catalog.verify(None).unwrap();
    assert_eq!(
        catalog
            .verify(Some(Deadline::after(std::time::Duration::ZERO)))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
}

#[test]
fn all_invalid_lifecycle_operations_leave_all_derived_authorities_unchanged() {
    let catalog = IndexCatalog::default();
    let id = IndexId::parse("lifecycle").unwrap();
    for generation in 1..=3 {
        catalog
            .publish_ready(ready(
                id.as_str(),
                generation,
                100,
                ConsistencyCapability::DeltaAware,
            ))
            .unwrap();
    }
    catalog
        .activate(&id, Generation(1), None, CommitSeq(1))
        .unwrap();
    catalog
        .activate(&id, Generation(2), Some(Generation(1)), CommitSeq(2))
        .unwrap();
    for generation in 4..=5 {
        let mut record = ready(
            id.as_str(),
            generation,
            100,
            ConsistencyCapability::Synchronous,
        );
        record.state = LifecycleState::Building;
        catalog.register(record).unwrap();
    }
    catalog.mark_failed(&id, Generation(5), "EXPECTED").unwrap();
    for operation in 0..18 {
        let before = complete_snapshot(&catalog);
        let result = match operation {
            0 => catalog.register(ready(
                id.as_str(),
                6,
                100,
                ConsistencyCapability::Synchronous,
            )),
            1 => {
                let mut record = ready(id.as_str(), 0, 100, ConsistencyCapability::Synchronous);
                record.state = LifecycleState::Building;
                catalog.register(record)
            }
            2 => catalog.publish_ready(ready(
                id.as_str(),
                3,
                100,
                ConsistencyCapability::Synchronous,
            )),
            3 => {
                let mut record = ready(id.as_str(), 6, 100, ConsistencyCapability::Synchronous);
                record.watermark.delta_seq = CommitSeq(99);
                catalog.publish_ready(record)
            }
            4 | 5 => {
                let mut watermark = catalog.get(&id, Generation(4)).unwrap().unwrap().watermark;
                watermark.delta_seq = CommitSeq(99);
                catalog.mark_ready(
                    &id,
                    Generation(if operation == 4 { 4 } else { 3 }),
                    watermark,
                )
            }
            6 | 7 => catalog.mark_failed(
                &id,
                Generation(if operation == 6 { 1 } else { 2 }),
                "INVALID",
            ),
            8 => catalog.advance_generation(&id, Generation(4), CommitSeq(101)),
            9 => catalog.advance_generation(&id, Generation(3), CommitSeq(99)),
            10 => catalog
                .activate(&id, Generation(3), Some(Generation(2)), CommitSeq(101))
                .map(|_| ()),
            11 => catalog
                .activate(&id, Generation(3), None, CommitSeq(100))
                .map(|_| ()),
            12 => catalog
                .rollback(&id, Generation(1), Generation(2), CommitSeq(101))
                .map(|_| ()),
            13 => catalog
                .rollback(&id, Generation(1), Generation(3), CommitSeq(100))
                .map(|_| ()),
            14 => catalog
                .reclaim(&id, &[Generation(1), Generation(2)], CommitSeq(100))
                .map(|_| ()),
            15 => catalog
                .reclaim(&id, &[Generation(1), Generation(1)], CommitSeq(100))
                .map(|_| ()),
            16 => catalog
                .reclaim(&id, &[Generation(1)], CommitSeq(2))
                .map(|_| ()),
            _ => catalog.mark_failed(&id, Generation(99), "MISSING"),
        };
        assert!(result.is_err(), "operation {operation}");
        assert_eq!(complete_snapshot(&catalog), before, "operation {operation}");
        assert_independent_membership_oracle(&catalog);
    }
}

#[test]
fn corrupt_previous_active_is_rejected_before_activation_or_rollback_changes_target() {
    for rollback in [false, true] {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("atomic-switch").unwrap();
        for generation in 1..=3 {
            catalog
                .publish_ready(ready(
                    id.as_str(),
                    generation,
                    10,
                    ConsistencyCapability::Synchronous,
                ))
                .unwrap();
        }
        catalog
            .activate(&id, Generation(1), None, CommitSeq(1))
            .unwrap();
        catalog
            .activate(&id, Generation(2), Some(Generation(1)), CommitSeq(2))
            .unwrap();
        catalog.write().unwrap().live.remove(
            &(id.clone(), Generation(2)),
            ConsistencyCapability::Synchronous,
        );
        let before = complete_snapshot(&catalog);
        let result = if rollback {
            catalog.rollback(&id, Generation(1), Generation(2), CommitSeq(3))
        } else {
            catalog.activate(&id, Generation(3), Some(Generation(2)), CommitSeq(3))
        };
        assert_eq!(result.unwrap_err().code, "CATALOG_FRONTIER_CORRUPT");
        assert_eq!(complete_snapshot(&catalog), before);
    }
}
