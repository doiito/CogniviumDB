// Preserve the strict publication contract at its original namespace floor.
#[test]
fn control_barriers_with_one_spare_entry_recover_exact_prefix_and_keep_original_descriptors() {
    use cognivium_common::positioned_io::read_exact_at;

    for point in FaultPoint::V4_MANIFEST {
        for unwind in [false, true] {
            let (root, mut config, governor, memory, provider) = setup();
            let retained = RetainedControlRoot(Some(root));
            let root = retained.0.as_ref().unwrap();
            // HEAD + two canonical slots + the original one temporary entry.
            // Reusing a slot must not require a larger directory allowance.
            config.max_directory_entries = 4;
            config.max_sealed_segments = 1;
            let mut owner = initialize(root, &config, &governor, &memory, &provider);
            let first_model = manifest(1);
            let first = owner.publish(&first_model, &Hooks::default()).unwrap();
            let pinned = first
                .control_version(DATABASE, DOMAIN, &first_model.current)
                .unwrap();
            let old_head = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
            let old_slot = std::fs::read(root.path().join("wal/MANIFEST-0.enc")).unwrap();
            drop(first);
            drop(owner.publish(&manifest(2), &Hooks::default()).unwrap());
            let head_before = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
            let hooks = Hooks::default();
            hooks
                .controller
                .arm(
                    point,
                    1,
                    if unwind {
                        FaultAction::Panic
                    } else {
                        FaultAction::Error
                    },
                )
                .unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                owner.publish(&manifest(3), &hooks)
            }));
            if unwind {
                assert!(outcome.is_err(), "{point:?}/panic");
            } else {
                assert!(outcome.unwrap().is_err(), "{point:?}/error");
            }
            let entries = std::fs::read_dir(root.path().join("wal"))
                .unwrap()
                .count();
            assert!(
                entries <= config.max_directory_entries,
                "{point:?}/{unwind}: entries={entries} exceeded the original cap"
            );
            let committed = matches!(
                point,
                FaultPoint::V4HeadReplaced
                    | FaultPoint::V4HeadDirectorySynced
                    | FaultPoint::V4BeforeMemoryInstall
            );
            if !committed {
                assert_eq!(
                    std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
                    head_before,
                    "{point:?}/{unwind} moved the authoritative head too early"
                );
            }
            let (recovered_owner, recovered) =
                reopen(root, &config, &governor, &memory, &provider).unwrap();
            assert_eq!(
                recovered.generation,
                if committed { 3 } else { 2 },
                "{point:?}/{unwind} recovered the wrong exact generation"
            );
            for (source, expected) in [(pinned.head(), &old_head), (pinned.manifest(), &old_slot)] {
                let mut bytes = vec![0_u8; expected.len()];
                read_exact_at(source, 0, &mut bytes).unwrap();
                assert_eq!(&bytes, expected, "{point:?}/{unwind} changed a pinned input");
                assert_eq!(*blake3::hash(&bytes).as_bytes(), source.digest);
            }
            drop(recovered_owner);
            drop(owner);
            assert_eq!(
                memory.snapshot().memory.used,
                super::resident_control::resident_control_charge_bytes(),
                "{point:?}/{unwind} retained a failed publication owner"
            );
            drop(pinned);
            assert_eq!(memory.snapshot().memory.used, 0);
        }
    }
}
