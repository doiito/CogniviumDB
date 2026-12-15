//! Exact durable publication inodes, without reopening a selected Control path.
use super::*;
use crate::encrypted_manifest::files::resident_control as control_versions;
use cognivium_common::positioned_io::{PositionedRead, read_exact_at};
use std::panic::{AssertUnwindSafe, catch_unwind};
mod operations;

struct Fixture<'a> {
    path: &'a Path,
    config: &'a LocalStorageConfig,
    readers: SemanticReaders<'a>,
    governor: &'a DeviceIoGovernor,
    memory: &'a SharedMemoryBudget,
    provider: &'a TestProvider,
}

impl<'a> Fixture<'a> {
    fn dependencies(&self) -> EncryptedOwnerDependencies<'a, 'a> {
        EncryptedOwnerDependencies {
            database_dir: self.path,
            config: self.config,
            readers: self.readers,
            governor: self.governor,
            memory: self.memory,
            provider: self.provider,
            root: trusted_root(),
        }
    }

    fn reopen(&self) -> (EncryptedManifestFiles<'a>, EncryptedManifest) {
        EncryptedManifestFiles::reopen(
            self.path,
            self.config,
            self.readers,
            self.governor,
            self.memory,
            self.provider,
            trusted_root(),
        )
        .unwrap()
    }
}

fn with_owner(run: impl FnOnce(EncryptedManifestFiles<'_>, EncryptedManifest, Fixture<'_>)) {
    let root = FailureRoot::new();
    write_root(root.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let readers = SemanticReaders {
        cache: &cache,
        codecs: &codecs,
    };
    let (owner, manifest) = EncryptedManifestFiles::initialize(
        root.path(),
        &config,
        readers,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    run(
        owner,
        manifest,
        Fixture {
            path: root.path(),
            config: &config,
            readers,
            governor: &governor,
            memory: &memory,
            provider: &provider,
        },
    );
}

fn calls(provider: &TestProvider) -> (u8, u64) {
    (
        provider.next.load(Ordering::SeqCst),
        provider.decrypted.load(Ordering::SeqCst),
    )
}

fn inputs(
    version: &control_versions::ResidentControlVersion,
) -> [&control_versions::ControlFile; 2] {
    let d = version.data.as_ref().unwrap();
    [&d.head, &d.manifest]
}

fn verify_physical(version: &control_versions::ResidentControlVersion, expected: &[Vec<u8>; 2]) {
    for (input, expected) in inputs(version).into_iter().zip(expected) {
        let mut bytes = vec![0; expected.len()];
        read_exact_at(input, 0, &mut bytes).unwrap();
        assert_eq!(&bytes, expected);
        assert_eq!(input.bytes, expected.len() as u64);
        assert_eq!(input.digest, *blake3::hash(expected).as_bytes());
        assert_eq!(input.read_at(&mut [0; 1], input.bytes).unwrap(), 0);
    }
}

struct FailureRoot(Option<tempfile::TempDir>);

impl FailureRoot {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }

    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}

impl Drop for FailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_storage_control_version_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn successful_storage_publisher_retains_both_original_readable_control_descriptors() {
    use std::os::unix::fs::MetadataExt;

    let directory = FailureRoot::new();
    write_root(directory.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = TestProvider::new();
    let (mut owner, first) = EncryptedManifestFiles::initialize(
        directory.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let next = next_generation(&first);
    owner.publish_from(Some(&first), &next).unwrap();
    let slot = owner.head.as_ref().unwrap().slot;
    let expected: Vec<_> = [HEAD_NAME, SLOT_NAMES[slot as usize]]
        .into_iter()
        .map(|name| {
            let s = fs::metadata(directory.path().join("base").join(name)).unwrap();
            (s.dev(), s.ino())
        })
        .collect();
    let mut descriptors = 0;
    for entry in fs::read_dir("/proc/self/fd").unwrap() {
        let entry = entry.unwrap();
        let Ok(s) = fs::metadata(entry.path()) else {
            continue;
        };
        if expected.contains(&(s.dev(), s.ino())) {
            let info =
                fs::read_to_string(Path::new("/proc/self/fdinfo").join(entry.file_name())).unwrap();
            let flags = info
                .lines()
                .find_map(|line| line.strip_prefix("flags:\t"))
                .unwrap();
            assert_ne!(
                u32::from_str_radix(flags, 8).unwrap() & 3,
                1,
                "original Control must be readable"
            );
            descriptors += 1;
        }
    }
    assert_eq!(
        descriptors, 2,
        "successful Storage publication must retain both original Control inodes"
    );
    std::hint::black_box(&owner);
}

#[test]
fn replaced_both_control_slots_keep_original_inputs_authentication_and_last_owner_fee() {
    with_owner(|mut owner, first, f| {
        let baseline = f.memory.usage().used;
        let view_metadata = owner
            .current_view
            .as_ref()
            .unwrap()
            .metadata_owner
            .as_ref()
            .unwrap()
            .bytes();
        assert!(view_metadata > 0 && baseline > view_metadata);
        let version = owner.control.as_ref().unwrap().clone();
        let slot = owner.head.as_ref().unwrap().slot;
        let expected = [HEAD_NAME, SLOT_NAMES[slot as usize]]
            .map(|name| fs::read(f.path.join("base").join(name)).unwrap());
        let mut current = first.clone();
        for _ in 0..4 {
            let next = next_generation(&current);
            owner.publish_from(Some(&current), &next).unwrap();
            current = next;
            verify_physical(&version, &expected);
            let (head, model) = version.authenticate(&owner).unwrap();
            assert_eq!(head.head.generation, first.generation);
            assert_eq!(model.manifest, first);
        }
        assert_ne!(
            fs::read(f.path.join("base").join(SLOT_NAMES[slot as usize])).unwrap(),
            expected[1]
        );
        assert_eq!(
            f.memory.usage().used,
            baseline + control_versions::charge_bytes()
        );
        drop(owner);
        // Control still owns the original ledger and registry, but not the view.
        assert_eq!(f.memory.usage().used, baseline - view_metadata);
        verify_physical(&version, &expected);
        drop(version);
        assert_eq!(f.memory.usage().used, 0);
    });
}

#[test]
fn authenticated_reopen_retains_exact_opened_control_and_both_models_match() {
    with_owner(|owner, first, f| {
        let expected = [
            HEAD_NAME,
            SLOT_NAMES[owner.head.as_ref().unwrap().slot as usize],
        ]
        .map(|name| fs::read(f.path.join("base").join(name)).unwrap());
        let original = owner.control.as_ref().unwrap().clone();
        drop(owner);
        let (reopened, manifest) = f.reopen();
        assert_eq!(manifest, first);
        let version = reopened.control.as_ref().unwrap();
        verify_physical(version, &expected);
        let (head, model) = version.authenticate(&reopened).unwrap();
        assert_eq!(head.head.generation, first.generation);
        assert_eq!(model.manifest, first);
        // A fresh reopen has its own authenticated publication ledger.
        let before = calls(f.provider);
        assert_eq!(
            original.authenticate(&reopened).err().unwrap().code,
            "STORAGE_CORRUPT"
        );
        assert_eq!(calls(f.provider), before);
    });
}

#[test]
fn replaced_visible_control_paths_do_not_replace_original_authentication_inputs() {
    with_owner(|owner, first, f| {
        let version = owner.control.as_ref().unwrap().clone();
        let slot = owner.head.as_ref().unwrap().slot;
        let expected = [HEAD_NAME, SLOT_NAMES[slot as usize]]
            .map(|name| fs::read(f.path.join("base").join(name)).unwrap());
        for (i, name) in [HEAD_NAME, SLOT_NAMES[slot as usize]]
            .into_iter()
            .enumerate()
        {
            let path = f.path.join("base").join(name);
            fs::rename(&path, path.with_extension("saved")).unwrap();
            fs::write(&path, vec![0x55; expected[i].len()]).unwrap();
        }
        verify_physical(&version, &expected);
        let (_, model) = version.authenticate(&owner).unwrap();
        assert_eq!(model.manifest, first);
        let inventory = owner.backup_inventory(&first).unwrap();
        assert_eq!(inventory.files.len(), 2);
        // Inventory paths still require physical-input SPI in the next phase;
        // every copy must compare the retained expected physical digest.
        assert_ne!(fs::read(&inventory.files[0]).unwrap(), expected[0]);
    });
}

#[test]
fn removed_visible_control_names_preserve_original_readable_versions() {
    with_owner(|owner, first, f| {
        let version = owner.control.as_ref().unwrap().clone();
        let slot = owner.head.as_ref().unwrap().slot;
        for name in [HEAD_NAME, SLOT_NAMES[slot as usize]] {
            fs::remove_file(f.path.join("base").join(name)).unwrap();
        }
        let (_, model) = version.authenticate(&owner).unwrap();
        assert_eq!(model.manifest, first);
    });
}

#[test]
fn original_control_short_extra_eof_and_ciphertext_damage_refuse_without_memory_leaks() {
    for selected in 0..2 {
        for damage in 0..3 {
            with_owner(|owner, _, f| {
                use std::io::{Seek, SeekFrom};
                let version = owner.control.as_ref().unwrap();
                let slot = owner.head.as_ref().unwrap().slot;
                let path = f
                    .path
                    .join("base")
                    .join([HEAD_NAME, SLOT_NAMES[slot as usize]][selected]);
                let original = fs::read(&path).unwrap();
                let mut file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                match damage {
                    0 => file.set_len(original.len() as u64 - 1).unwrap(),
                    1 => {
                        file.seek(SeekFrom::End(0)).unwrap();
                        file.write_all(&[0x65]).unwrap();
                    }
                    _ => {
                        file.seek(SeekFrom::End(-1)).unwrap();
                        file.write_all(&[original[original.len() - 1] ^ 0x80])
                            .unwrap();
                    }
                }
                file.sync_all().unwrap();
                let baseline = f.memory.usage().used;
                assert!(
                    version.authenticate(&owner).is_err(),
                    "selected={selected}/damage={damage}"
                );
                assert_eq!(f.memory.usage().used, baseline);
            });
        }
    }
}

#[test]
fn pending_control_original_parent_exact_and_one_short_refuse_before_namespace_or_kms() {
    with_owner(|mut owner, first, f| {
        let baseline = f.memory.usage().used;
        let fee = control_versions::charge_bytes();
        let pressure = f
            .memory
            .reserve(f.memory.usage().limit - baseline - fee)
            .unwrap();
        let pending = control_versions::PendingControlVersion::new(&owner).unwrap();
        assert_eq!(f.memory.usage().used, f.memory.usage().limit);
        drop(pending);
        drop(pressure);
        let pressure = f
            .memory
            .reserve(f.memory.usage().limit - baseline - fee + 1)
            .unwrap();
        let before = calls(f.provider);
        let io = f.governor.snapshot().unwrap();
        let disk = fs::read(f.path.join("base/MANIFEST.head")).unwrap();
        let next = next_generation(&first);
        let error = owner
            .prepare_control_publication(Some(&first), &next, None)
            .err()
            .unwrap();
        assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
        assert_eq!(f.governor.snapshot().unwrap().classes, io.classes);
        assert_eq!(calls(f.provider), before);
        assert_eq!(fs::read(f.path.join("base/MANIFEST.head")).unwrap(), disk);
        assert_eq!(f.memory.usage().used, baseline + pressure.bytes());
        drop(pressure);
        assert_eq!(f.memory.usage().used, baseline);
    });
}

#[test]
fn original_resident_version_survives_detach_rebind_without_reallocation_or_new_key_work() {
    with_owner(|owner, first, f| {
        let version = owner.control.as_ref().unwrap().clone();
        let baseline = f.memory.usage().used;
        let before = calls(f.provider);
        let mut detached = Some(owner.detach().unwrap());
        assert!(Arc::ptr_eq(&version, &detached.as_ref().unwrap().control));
        let wrong = memory();
        let mut foreign = f.dependencies();
        foreign.memory = &wrong;
        assert!(EncryptedManifestFiles::rebind(foreign, &mut detached).is_err());
        assert!(detached.is_some());
        assert_eq!(f.memory.usage().used, baseline);
        let pressure = f
            .memory
            .reserve(f.memory.usage().limit - baseline - 1)
            .unwrap();
        let owner = EncryptedManifestFiles::rebind(f.dependencies(), &mut detached).unwrap();
        assert!(Arc::ptr_eq(&version, owner.control.as_ref().unwrap()));
        assert_eq!(f.memory.usage().used, baseline + pressure.bytes());
        assert_eq!(calls(f.provider), before);
        drop(pressure);
        let (_, model) = version.authenticate(&owner).unwrap();
        assert_eq!(model.manifest, first);
    });
}

#[test]
fn authentication_keeps_decoded_control_charges_until_the_last_model_drop() {
    with_owner(|owner, first, f| {
        let baseline = f.memory.usage().used;
        let version = owner.control.as_ref().unwrap();
        let (head, model) = version.authenticate(&owner).unwrap();
        assert_eq!(model.manifest, first);
        assert!(f.memory.usage().used > baseline);
        drop(head);
        assert!(f.memory.usage().used > baseline);
        drop(model);
        assert_eq!(f.memory.usage().used, baseline);
    });
}

#[test]
fn foreign_domain_key_policy_and_io_domain_refuse_original_version_before_io_or_kms() {
    with_owner(|owner, _, f| {
        let version = owner.control.as_ref().unwrap();
        let foreign_io = governor();
        for kind in 0..3 {
            let mut dependencies = f.dependencies();
            match kind {
                0 => dependencies.root.security_domain = [88; 16],
                1 => dependencies.root.historical_key_ids = &[ROTATED_KEY_ID],
                _ => dependencies.governor = &foreign_io,
            }
            let foreign =
                EncryptedManifestFiles::new(dependencies, Some(owner.physical_metrics.clone()))
                    .unwrap();
            let before = calls(f.provider);
            let original = f.governor.snapshot().unwrap();
            let other = foreign_io.snapshot().unwrap();
            assert_eq!(
                version.authenticate(&foreign).err().unwrap().code,
                "STORAGE_CORRUPT"
            );
            assert_eq!(calls(f.provider), before);
            assert_eq!(f.governor.snapshot().unwrap().classes, original.classes);
            assert_eq!(foreign_io.snapshot().unwrap().classes, other.classes);
        }
    });
}

#[test]
fn pending_control_errors_and_unwind_keep_old_version_and_refund_pending_at_each_boundary() {
    for point in [
        FaultPoint::SlotFileSynced,
        FaultPoint::SlotReplaced,
        FaultPoint::SlotDirectorySynced,
        FaultPoint::HeadFileSynced,
        FaultPoint::HeadReplaced,
        FaultPoint::HeadDirectorySynced,
    ] {
        for unwind in [false, true] {
            with_owner(|mut owner, first, f| {
                let version = owner.control.as_ref().unwrap().clone();
                let baseline = f.memory.usage().used;
                let next = next_generation(&first);
                let result = catch_unwind(AssertUnwindSafe(|| {
                    owner.publish_with_hook(Some(&first), &next, &|p| {
                        if p == point {
                            if unwind {
                                panic!("original Control fault {point:?}");
                            }
                            return Err(StableError::new(
                                "CONTROL_VERSION_FAULT",
                                "original boundary",
                            ));
                        }
                        Ok(())
                    })
                }));
                if unwind {
                    assert!(result.is_err());
                } else {
                    assert_eq!(result.unwrap().unwrap_err().code, "CONTROL_VERSION_FAULT");
                }
                assert!(owner.recovery_status().recovery_required);
                assert!(Arc::ptr_eq(&version, owner.control.as_ref().unwrap()));
                assert_eq!(f.memory.usage().used, baseline);
                let (_, model) = version.authenticate(&owner).unwrap();
                assert_eq!(model.manifest, first);
                drop(model);
                drop(owner);
                let (reopened, recovered) = f.reopen();
                assert!(recovered == first || recovered == next);
                assert!(!reopened.recovery_status().recovery_required);
            });
        }
    }
}

#[test]
fn abandoned_prepared_control_refunds_pending_owner_and_leaves_original_control_usable() {
    with_owner(|mut owner, first, f| {
        let baseline = f.memory.usage().used;
        let original = owner.control.as_ref().unwrap().clone();
        let next = next_generation(&first);
        let ready = owner
            .prepare_control_publication(Some(&first), &next, None)
            .unwrap();
        assert!(f.memory.usage().used > baseline);
        drop(ready);
        assert_eq!(f.memory.usage().used, baseline);
        assert!(Arc::ptr_eq(&original, owner.control.as_ref().unwrap()));
        assert_eq!(original.authenticate(&owner).unwrap().1.manifest, first);
        assert!(!owner.recovery_status().recovery_required);
    });
}
