//! Original-parent accounting, phase isolation and legacy wire compatibility.
use super::*;

fn records(count: usize) -> impl Iterator<Item = RetirementRecord> {
    (0..count).map(|ordinal| {
        let file_id = format!("{:020}-{ordinal:04}", 1);
        RetirementRecord {
            name: format!("BASE-{file_id}.cvseg.enc"),
            physical: EncryptedFileBinding {
                file_id,
                object_id: (ordinal as u128 + 1).to_le_bytes(),
                generation: 1,
                key_id: "old-key".into(),
                logical_bytes: 128,
                logical_digest: [5; 32],
                physical_bytes: 512,
                physical_digest: [6; 32],
                header_digest: [7; 32],
                terminal_digest: [8; 32],
                data_frames: 1,
            },
            retired_generation: 2,
            phase: RetirementPhase::Published,
        }
    })
}

#[test]
fn shared_entries_keep_original_parent_fees_until_last_individual_reference() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let memory = parent.child(1024 * 1024);
    let source = RetirementCatalog::default()
        .append(&memory, 64, records(64))
        .unwrap();
    let original = memory.usage().used;
    let mut survivor = source.phase_candidate(&memory, |_| false).unwrap();
    assert!(
        source
            .iter()
            .zip(survivor.iter())
            .all(|(a, b)| std::ptr::eq(a, b))
    );
    assert!(memory.usage().used > original);
    assert!(memory.usage().used - original < original / 4);
    assert_eq!(parent.usage().used, memory.usage().used);
    drop(source);
    assert!(memory.usage().used >= original / 2);
    survivor
        .advance_unique(|i, r| (i == 0).then(|| r.phase.clone()))
        .unwrap();
    assert_eq!(survivor.len(), 1);
    assert!(
        memory.usage().used < original / 4,
        "removed entries retained their original record fees"
    );
    let last = survivor.clone();
    let charged = memory.usage().used;
    drop(survivor);
    assert_eq!(memory.usage().used, charged);
    assert_eq!(parent.usage().used, charged);
    assert_eq!(last.iter().next().unwrap(), &records(1).next().unwrap());
    drop(last);
    assert_eq!((memory.usage().used, parent.usage().used), (0, 0));
}

#[test]
fn prepaid_phase_copies_are_independent_and_unpaid_shared_mutation_is_refused() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let source = RetirementCatalog::default()
        .append(&memory, 3, records(3))
        .unwrap();
    let wire = serde_json::to_vec(&source).unwrap();
    let mut intent = source.phase_candidate(&memory, |i| i == 0).unwrap();
    let mut quarantined = source.phase_candidate(&memory, |i| i == 1).unwrap();
    intent
        .advance_unique(|i, r| {
            Some(if i == 0 {
                RetirementPhase::MoveIntent
            } else {
                r.phase.clone()
            })
        })
        .unwrap();
    quarantined
        .advance_unique(|i, r| {
            Some(if i == 1 {
                RetirementPhase::Quarantined {
                    started_unix_millis: 42,
                }
            } else {
                r.phase.clone()
            })
        })
        .unwrap();
    assert_eq!(serde_json::to_vec(&source).unwrap(), wire);
    assert_eq!(
        intent.iter().nth(1).unwrap().phase,
        RetirementPhase::Published
    );
    assert_eq!(
        quarantined.iter().next().unwrap().phase,
        RetirementPhase::Published
    );
    assert_eq!(
        intent.iter().next().unwrap().phase,
        RetirementPhase::MoveIntent
    );
    assert_eq!(
        quarantined.iter().nth(1).unwrap().phase,
        RetirementPhase::Quarantined {
            started_unix_millis: 42
        }
    );
    let mut refused = source.phase_candidate(&memory, |_| false).unwrap();
    let before = memory.usage().used;
    assert_eq!(
        refused
            .advance_unique(|_, _| Some(RetirementPhase::MoveIntent))
            .unwrap_err()
            .code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert_eq!(memory.usage().used, before);
    assert_eq!(serde_json::to_vec(&source).unwrap(), wire);
    assert_eq!(serde_json::to_vec(&refused).unwrap(), wire);
    drop(source);
    drop(intent);
    drop(quarantined);
    assert!(refused.is_paid_on(&memory));
    drop(refused);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn phase_sharing_refuses_foreign_account_and_original_shortage_without_leaks() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let foreign = SharedMemoryBudget::new(1024 * 1024);
    let source = RetirementCatalog::default()
        .append(&memory, 3, records(3))
        .unwrap();
    let entered = std::cell::Cell::new(false);
    assert_eq!(
        source
            .phase_candidate(&foreign, |_| {
                entered.set(true);
                true
            })
            .unwrap_err()
            .code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert!(!entered.get());
    assert_eq!(foreign.usage().used, 0);
    let pressure = memory
        .reserve(memory.usage().limit - memory.usage().used - 1)
        .unwrap();
    let before = memory.usage().used;
    assert_eq!(
        source.phase_candidate(&memory, |_| true).unwrap_err().code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert_eq!(memory.usage().used, before);
    assert!(source.iter().all(|r| r.phase == RetirementPhase::Published));
    drop(pressure);
    let paid = source.phase_candidate(&memory, |_| true).unwrap();
    assert!(paid.is_paid_on(&memory));
    drop(source);
    drop(paid);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn decoded_shared_entries_keep_legacy_record_wire_and_reject_unknown_fields() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let rows = records(3).collect::<Vec<_>>();
    let legacy = serde_json::to_vec(&rows).unwrap();
    let mut decoded: RetirementCatalog = serde_json::from_slice(&legacy).unwrap();
    assert!(!decoded.is_paid_on(&memory));
    assert_eq!(memory.usage().used, 0);
    decoded.pay_decoded(&memory).unwrap();
    assert!(decoded.is_paid_on(&memory));
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), legacy);
    assert_eq!(
        decoded.pay_decoded(&memory).unwrap_err().code,
        "STORAGE_MANIFEST_MEMORY"
    );
    let mut unknown: serde_json::Value = serde_json::from_slice(&legacy).unwrap();
    unknown[0]["account"] = serde_json::json!("untrusted");
    assert!(serde_json::from_value::<RetirementCatalog>(unknown).is_err());
    let survivor = decoded.phase_candidate(&memory, |_| false).unwrap();
    drop(decoded);
    assert_eq!(serde_json::to_vec(&survivor).unwrap(), legacy);
    drop(survivor);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn inconsistent_copy_selection_cannot_spend_node_fees_and_refunds_both_directions() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let count = 256;
    let source = RetirementCatalog::default()
        .append(&memory, count, records(count))
        .unwrap();
    let wire = serde_json::to_vec(&source).unwrap();
    for increase in [true, false] {
        let calls = std::cell::Cell::new(0);
        let before = memory.usage().used;
        let result = source.phase_candidate(&memory, |index| {
            let initial = calls.get() < count;
            calls.set(calls.get() + 1);
            index == 0 && initial != increase
        });
        assert_eq!(result.unwrap_err().code, "STORAGE_MANIFEST_MEMORY");
        assert_eq!(memory.usage().used, before);
        assert_eq!(serde_json::to_vec(&source).unwrap(), wire);
    }
    drop(source);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn readonly_handles_share_paid_records_at_zero_headroom_and_refund_last_parent_reference() {
    let parent = SharedMemoryBudget::new(2 * 1024 * 1024);
    let memory = parent.child(1024 * 1024);
    let foreign = parent.child(1024 * 1024);
    let source = RetirementCatalog::default()
        .append(&memory, 3, records(3))
        .unwrap();
    assert_eq!(
        source.shared_entries(&foreign).err().unwrap().code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert_eq!(foreign.usage().used, 0);
    let vector_fee = memory
        .reserve(3 * size_of::<RetirementEntry>() + 128)
        .unwrap();
    let pressure = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    let full = memory.usage().used;
    let mut handles = source.shared_entries(&memory).unwrap().collect::<Vec<_>>();
    assert_eq!(memory.usage().used, full);
    assert_eq!(parent.usage().used, full);
    assert!(
        source
            .iter()
            .zip(&handles)
            .all(|(a, b)| std::ptr::eq(a, &**b))
    );
    drop(pressure);
    drop(source);
    assert!(
        handles
            .iter()
            .all(|r| r.phase == RetirementPhase::Published)
    );
    let last_first = handles[0].clone();
    let retained = memory.usage().used;
    drop(handles.remove(0));
    assert_eq!(memory.usage().used, retained);
    assert_eq!(last_first.physical.file_id, "00000000000000000001-0000");
    drop(last_first);
    assert!(memory.usage().used < retained);
    assert_eq!(parent.usage().used, memory.usage().used);
    drop(handles);
    assert_eq!(memory.usage().used, vector_fee.bytes());
    drop(vector_fee);
    assert_eq!(
        (
            parent.usage().used,
            memory.usage().used,
            foreign.usage().used
        ),
        (0, 0, 0)
    );
}
