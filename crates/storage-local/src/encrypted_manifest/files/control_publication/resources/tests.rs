//! Measure the actual ticket; never duplicate its accounting formula.
use super::*;

#[test]
fn bounded_control_work_exact_original_account_and_one_short_refund_every_fee() {
    let config = LocalStorageConfig::default();
    let directory = Path::new("base");
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let work = ControlWork::new(directory, &config, &memory, 8, 4096).unwrap();
    let charged = memory.usage().used;
    assert!(charged > 4096 && charged < config.max_manifest_bytes);
    drop(work);
    assert_eq!(memory.usage().used, 0);
    let exact = SharedMemoryBudget::new(charged);
    let work = ControlWork::new(directory, &config, &exact, 8, 4096).unwrap();
    assert_eq!(exact.usage().used, charged);
    drop(work);
    assert_eq!(exact.usage().used, 0);
    let short = SharedMemoryBudget::new(charged - 1);
    let error = ControlWork::new(directory, &config, &short, 8, 4096)
        .err()
        .expect("one byte short");
    assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
    assert_eq!(short.usage().used, 0);
}

#[test]
fn bounded_control_work_refuses_invalid_payload_and_keeps_original_seal_account() {
    let config = LocalStorageConfig::default();
    let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    for capacity in [0, config.max_manifest_bytes + 1, usize::MAX] {
        assert_eq!(
            ControlWork::new(Path::new("base"), &config, &memory, 8, capacity)
                .err()
                .expect("invalid capacity")
                .code,
            "STORAGE_LIMIT"
        );
        assert_eq!(memory.usage().used, 0);
    }
    let work = ControlWork::new(Path::new("base"), &config, &memory, 8, 4096).unwrap();
    assert_eq!(work.payload_capacity, 4096);
    assert!(work.seal.matches(&memory));
    let foreign = SharedMemoryBudget::new(memory.usage().limit);
    assert!(!work.seal.matches(&foreign));
    assert_eq!(foreign.usage().used, 0);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}
