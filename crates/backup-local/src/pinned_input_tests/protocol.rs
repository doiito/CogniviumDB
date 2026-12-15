use std::io::{Read, Seek, SeekFrom, Write};

use super::*;

#[test]
fn pinned_prefix_survives_unlink_and_append_without_moving_shared_file_cursor() {
    let root = FailureRoot::new();
    let path = root.path().join("source");
    let original = b"original-prefix";
    fs::write(&path, original).unwrap();
    let mut writer = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let input = writer.try_clone().unwrap();
    writer.seek(SeekFrom::End(0)).unwrap();
    writer.write_all(b"-concurrent-tail").unwrap();
    writer.seek(SeekFrom::Start(3)).unwrap();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let mut plan = owned_plan(&memory);
    plan.add_pinned(
        "wal/current".into(),
        descriptor(&path, original),
        Arc::new(input),
        BackupSourceExtent::Prefix,
    )
    .unwrap();
    fs::remove_file(&path).unwrap();
    let output = root.path().join("backup");
    crate::publish(plan, &output, 7, 1, |_| {
        assert!(memory.usage().used > 0);
        assert_eq!(writer.stream_position().unwrap(), 3);
        Ok(())
    })
    .unwrap();
    assert_eq!(writer.stream_position().unwrap(), 3);
    assert_eq!(fs::read(output.join("wal/current")).unwrap(), original);
    assert_eq!(
        crate::verify(&output, &BackupLimits::default())
            .unwrap()
            .bytes,
        original.len() as u64
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn complete_growth_truncation_and_same_length_rewrite_never_publish_bad_version() {
    for (mode, changed, preflight) in [
        (
            BackupSourceExtent::Complete,
            b"original-tail".as_slice(),
            true,
        ),
        (BackupSourceExtent::Prefix, b"short".as_slice(), true),
        (BackupSourceExtent::Prefix, b"changed!".as_slice(), false),
    ] {
        let root = FailureRoot::new();
        let path = root.path().join("source");
        fs::write(&path, b"original").unwrap();
        let memory = SharedMemoryBudget::new(64 * 1024);
        let mut plan = owned_plan(&memory);
        plan.add_pinned(
            "base/data".into(),
            descriptor(&path, b"original"),
            Arc::new(File::open(&path).unwrap()),
            mode,
        )
        .unwrap();
        fs::write(&path, changed).unwrap();
        let output = root.path().join("backup");
        let error = crate::publish(plan, &output, 7, 1, |_| {
            panic!("invalid snapshot reached semantic validation")
        })
        .unwrap_err();
        assert_eq!(error.code, "BACKUP_CORRUPT");
        assert!(!output.join(crate::MANIFEST).exists());
        assert_eq!(output.exists(), !preflight);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn old_path_sources_keep_strict_eof_and_mix_with_sorted_pinned_inputs() {
    let root = FailureRoot::new();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let mut plan = owned_plan(&memory);
    for (name, pinned) in [("z/pinned", true), ("m/path", false), ("a/pinned", true)] {
        let path = root.path().join(name.replace('/', "-"));
        fs::write(&path, name).unwrap();
        let source = descriptor(&path, name.as_bytes());
        if pinned {
            plan.add_pinned(
                name.into(),
                source,
                Arc::new(File::open(&path).unwrap()),
                BackupSourceExtent::Complete,
            )
            .unwrap();
            fs::remove_file(path).unwrap();
        } else {
            plan.add(name.into(), source).unwrap();
        }
    }
    let output = root.path().join("mixed");
    let manifest = crate::publish(plan, &output, 7, 1, |_| Ok(())).unwrap();
    for name in manifest.files.keys() {
        assert_eq!(fs::read(output.join(name)).unwrap(), name.as_bytes());
    }
    assert_eq!(memory.usage().used, 0);

    let path = root.path().join("strict");
    fs::write(&path, b"original-tail").unwrap();
    let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
    plan.add("strict".into(), descriptor(&path, b"original"))
        .unwrap();
    let output = root.path().join("strict-output");
    assert_eq!(
        crate::publish(plan, &output, 7, 1, |_| Ok(()))
            .unwrap_err()
            .code,
        "BACKUP_CORRUPT"
    );
    assert!(!output.exists());
}

#[test]
fn pin_requires_parent_original_digest_and_unique_nonconflicting_inventory() {
    let root = FailureRoot::new();
    let path = root.path().join("source");
    fs::write(&path, b"abc").unwrap();
    let input = Arc::new(File::open(&path).unwrap());
    let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
    assert_eq!(
        plan.add_pinned(
            "a".into(),
            descriptor(&path, b"abc"),
            input.clone(),
            BackupSourceExtent::Complete
        )
        .unwrap_err()
        .code,
        "BACKUP_LIMIT"
    );
    assert!(plan.sources().is_empty());
    let memory = SharedMemoryBudget::new(64 * 1024);
    let mut plan = owned_plan(&memory);
    for digest in [
        None,
        Some(cognivium_common::Digest {
            algorithm: "sha256".into(),
            value: "11".repeat(32),
        }),
        Some(cognivium_common::Digest {
            algorithm: "blake3".into(),
            value: "invalid".into(),
        }),
    ] {
        let mut source = descriptor(&path, b"abc");
        source.expected_digest = digest;
        assert_eq!(
            plan.add_pinned(
                "a".into(),
                source,
                input.clone(),
                BackupSourceExtent::Complete
            )
            .unwrap_err()
            .code,
            "BACKUP_CORRUPT"
        );
        assert!(plan.sources().is_empty());
    }
    plan.add_pinned(
        "a".into(),
        descriptor(&path, b"abc"),
        input.clone(),
        BackupSourceExtent::Complete,
    )
    .unwrap();
    for name in ["a", "a/child", "../escape"] {
        assert!(
            plan.add_pinned(
                name.into(),
                descriptor(&path, b"abc"),
                input.clone(),
                BackupSourceExtent::Complete
            )
            .is_err()
        );
        assert_eq!(plan.sources().len(), 1);
    }
    drop(plan);
    assert_eq!(memory.usage().used, 0);
    let mut bytes = String::new();
    (&*input).read_to_string(&mut bytes).unwrap();
    assert_eq!(bytes, "abc");
}

#[test]
fn old_path_plan_adds_no_pin_fee_and_first_pin_refusal_refunds_all_new_charges() {
    let root = FailureRoot::new();
    let path = root.path().join("source");
    fs::write(&path, b"original").unwrap();
    let input = Arc::new(File::open(&path).unwrap());
    let memory = SharedMemoryBudget::new(4096);
    let mut plan = owned_plan(&memory);
    let original_fee = memory.usage().used;
    assert_eq!(
        original_fee,
        std::mem::size_of::<crate::source_owners::SourceOwners>()
    );
    let pressure = memory
        .reserve(memory.usage().limit - original_fee - 1)
        .unwrap();
    let before = memory.usage().used;
    assert_eq!(
        plan.add_pinned(
            "data".into(),
            descriptor(&path, b"original"),
            input.clone(),
            BackupSourceExtent::Complete
        )
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(memory.usage().used, before);
    assert_eq!(Arc::strong_count(&input), 1);
    assert!(plan.sources().is_empty());
    drop(pressure);
    plan.add("data".into(), descriptor(&path, b"original"))
        .unwrap();
    let output = root.path().join("backup");
    crate::publish(plan, &output, 7, 1, |_| Ok(())).unwrap();
    assert_eq!(memory.usage().used, 0);
}
