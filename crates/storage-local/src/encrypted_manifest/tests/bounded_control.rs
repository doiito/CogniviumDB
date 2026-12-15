//! Independent wire bytes and original-account admission bounds.
use super::*;
use crate::encrypted_manifest::retired::{RetirementCatalog, RetirementPhase, RetirementRecord};
use cognivium_common::SharedMemoryBudget;

#[test]
fn counted_and_prepaid_encoding_match_v7_v8_wire_across_phase_and_generation_widths() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    for generation in [9, 10, u64::MAX] {
        let (mut active, config) = fixture();
        active.generation = generation;
        active.logical.generation = generation;
        active.physical[0].key_id = r#"test\"key"#.into();
        let allowed = [r#"test\"key"#];
        let mut models = vec![active.clone()];
        for phase in [
            RetirementPhase::Published,
            RetirementPhase::MoveIntent,
            RetirementPhase::Quarantined {
                started_unix_millis: u64::MAX,
            },
        ] {
            let mut model = active.clone();
            let record = RetirementRecord {
                name: model.logical.bases[0].file.name.clone(),
                physical: model.physical.remove(0),
                retired_generation: 2,
                phase,
            };
            model.logical.bases.clear();
            model.format_version = RETIREMENT_FORMAT_VERSION;
            model.retired = RetirementCatalog::default()
                .append(&memory, 1, std::iter::once(record))
                .unwrap();
            models.push(model);
        }
        let mut empty = active.clone();
        empty.logical.bases.clear();
        empty.physical.clear();
        empty.format_version = RETIREMENT_FORMAT_VERSION;
        models.push(empty);
        for model in models {
            let independent = serde_json::to_vec(&model).unwrap();
            let bytes = model.plaintext_len(&config).unwrap();
            assert_eq!(bytes, independent.len());
            let prepaid = model
                .encode_plaintext_bounded(&config, DATABASE_ID, SECURITY_DOMAIN, &allowed, bytes)
                .unwrap();
            assert_eq!(prepaid, independent);
            assert_eq!(prepaid.capacity(), bytes);
            assert_eq!(
                model
                    .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, &allowed)
                    .unwrap(),
                independent
            );
            assert_eq!(
                super::super::encoding::encoded_len(&model, bytes).unwrap(),
                bytes
            );
            assert_eq!(
                super::super::encoding::encoded_len(&model, bytes - 1)
                    .unwrap_err()
                    .code,
                "STORAGE_LIMIT"
            );
        }
    }
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn bounded_control_encoding_refuses_short_invalid_capacity_and_corrupt_models() {
    let (mut model, config) = fixture();
    let bytes = model.plaintext_len(&config).unwrap();
    for capacity in [0, bytes - 1, config.max_manifest_bytes + 1, usize::MAX] {
        assert_eq!(
            model
                .encode_plaintext_bounded(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS, capacity)
                .unwrap_err()
                .code,
            "STORAGE_LIMIT"
        );
    }
    model.database_id = [9; 16];
    // Counting is not an authentication proof. The paid encoder must reject.
    assert!(model.plaintext_len(&config).is_ok());
    assert_eq!(
        model
            .encode_plaintext_bounded(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS, bytes)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
}
