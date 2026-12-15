//! Structural debt proof and its original account survive model ownership.
use super::*;
use crate::encrypted_manifest::retired::{RetirementCatalog, RetirementPhase, RetirementRecord};
use cognivium_common::SharedMemoryBudget;

fn retired_fixture(memory: &SharedMemoryBudget) -> (EncryptedManifest, LocalStorageConfig) {
    let (mut model, config) = fixture();
    let record = RetirementRecord {
        name: model.logical.bases[0].file.name.clone(),
        physical: model.physical.remove(0),
        retired_generation: 2,
        phase: RetirementPhase::Published,
    };
    model.logical.bases.clear();
    model.generation = 2;
    model.logical.generation = 2;
    model.format_version = RETIREMENT_FORMAT_VERSION;
    model.retired = RetirementCatalog::default()
        .append(memory, 1, std::iter::once(record))
        .unwrap();
    (model, config)
}

#[test]
fn v8_retirement_roundtrip_keeps_original_binding_without_old_key_authority_and_refunds_last_model()
{
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let (model, config) = retired_fixture(&memory);
    let charged = memory.usage().used;
    assert!(charged > 0);
    let encoded = model
        .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, &["new-active-key"])
        .unwrap();
    let mut opened = EncryptedManifest::decode_plaintext(
        &encoded,
        &config,
        DATABASE_ID,
        SECURITY_DOMAIN,
        &["new-active-key"],
    )
    .unwrap();
    assert_eq!(opened, model);
    assert!(!opened.retired.is_paid_on(&memory));
    opened.retired.pay_decoded(&memory).unwrap();
    assert!(opened.retired.is_paid_on(&memory));
    let survivor = opened.clone();
    let with_decoded = memory.usage().used;
    assert!(with_decoded > charged);
    drop(opened);
    assert_eq!(memory.usage().used, with_decoded);
    drop(model);
    assert_eq!(memory.usage().used, with_decoded - charged);
    drop(survivor);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn v7_wire_omits_retirement_and_refuses_v8_debt_or_unknown_versions() {
    let (old, config) = fixture();
    let encoded = old
        .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
        .unwrap();
    assert!(
        serde_json::from_slice::<serde_json::Value>(&encoded)
            .unwrap()
            .get("retired")
            .is_none()
    );
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let (mut model, _) = retired_fixture(&memory);
    model.format_version = FORMAT_VERSION;
    assert_eq!(
        model
            .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .unwrap_err()
            .code,
        "STORAGE_CORRUPT"
    );
    model.format_version = RETIREMENT_FORMAT_VERSION + 1;
    assert_eq!(
        model
            .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .unwrap_err()
            .code,
        "INCOMPATIBLE_FORMAT"
    );
}

#[test]
fn v8_retirement_rejects_active_duplicate_path_generation_digest_and_directory_overflow() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let (model, config) = retired_fixture(&memory);
    for mutation in 0..5 {
        let mut bad = model.clone();
        let mut row = model.retired.iter().next().unwrap().clone();
        match mutation {
            0 => row.name = "../outside.cvseg.enc".into(),
            1 => row.retired_generation = row.physical.generation,
            2 => row.physical.physical_digest = [0; 32],
            3 => row.retired_generation = model.generation + 1,
            4 => {
                row.phase = RetirementPhase::Quarantined {
                    started_unix_millis: 0,
                }
            }
            _ => unreachable!(),
        }
        bad.retired = RetirementCatalog::default()
            .append(&memory, 1, std::iter::once(row))
            .unwrap();
        assert!(
            bad.validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
                .is_err()
        );
    }
    let mut duplicate = model.clone();
    duplicate.retired = model
        .retired
        .append(&memory, 1, model.retired.iter().cloned())
        .unwrap();
    assert!(
        duplicate
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .is_err()
    );
    let (mut active, _) = fixture();
    active.generation = 2;
    active.logical.generation = 2;
    active.format_version = RETIREMENT_FORMAT_VERSION;
    active.retired = model.retired.clone();
    assert!(
        active
            .validate(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .is_err()
    );
    let mut short = config;
    short.max_directory_entries = 3;
    assert_eq!(
        model
            .validate(&short, DATABASE_ID, SECURITY_DOMAIN, KEYS)
            .unwrap_err()
            .code,
        "STORAGE_LIMIT"
    );
}

#[test]
fn catalog_admission_refuses_before_evaluating_records_and_cannot_reuse_a_foreign_account() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let (model, _) = retired_fixture(&memory);
    let refused = SharedMemoryBudget::new(1);
    let entered = std::cell::Cell::new(false);
    let rows = model.retired.iter().cloned().inspect(|_| entered.set(true));
    assert_eq!(
        RetirementCatalog::default()
            .append(&refused, 1, rows)
            .unwrap_err()
            .code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert!(!entered.get());
    let foreign = SharedMemoryBudget::new(1024 * 1024);
    assert_eq!(
        model
            .retired
            .append(&foreign, 1, model.retired.iter().cloned())
            .unwrap_err()
            .code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert_eq!(foreign.usage().used, 0);
}

#[test]
fn control_encoding_keeps_exact_and_one_short_original_manifest_allocation_limits() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    for model in [fixture().0, retired_fixture(&memory).0] {
        for generation in [model.generation, 10] {
            let mut model = model.clone();
            model.generation = generation;
            model.logical.generation = generation;
            let canonical = serde_json::to_vec(&model).unwrap();
            let mut config = LocalStorageConfig {
                max_manifest_bytes: canonical.len(),
                ..LocalStorageConfig::default()
            };
            let encoded = model
                .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
                .unwrap();
            assert_eq!(encoded, canonical);
            assert!(
                encoded.capacity() <= config.max_manifest_bytes,
                "retained buffer {} exceeded original limit {}",
                encoded.capacity(),
                config.max_manifest_bytes
            );
            config.max_manifest_bytes -= 1;
            assert_eq!(
                model
                    .encode_plaintext(&config, DATABASE_ID, SECURITY_DOMAIN, KEYS)
                    .unwrap_err()
                    .code,
                "STORAGE_LIMIT"
            );
        }
    }
    assert_eq!(memory.usage().used, 0);
}
